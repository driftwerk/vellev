mod common;

use common::*;
use vellev_storage::{Batch, GroupCommitter, Outcome};

#[tokio::test]
async fn data_survives_a_restart_with_nothing_held_locally() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![
            create("notes"),
            upsert("notes", 1, 10),
            upsert("notes", 2, 20),
        ])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    let position = writer
        .commit(vec![upsert("notes", 2, 21), upsert("notes", 3, 30)])
        .await
        .unwrap()
        .position;
    drop(writer);

    let reopened = cluster.open().await;
    reopened.partition().read(|state| {
        assert_eq!(state.position(), position);
        assert_eq!(n_of(state, "notes", 1), Some(10));
        assert_eq!(n_of(state, "notes", 2), Some(21));
        assert_eq!(n_of(state, "notes", 3), Some(30));
        assert_eq!(state.count(&name("notes")), 3);
        assert_eq!(
            state.get(&name("notes"), id(2)).unwrap().vector,
            Some(&[21.0, 0.5][..])
        );
        assert_eq!(state.collection(&name("notes")), Some(&schema("notes")));
    });
}

#[tokio::test]
async fn a_rejected_mutation_fails_the_whole_batch_and_changes_nothing() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    let position = writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap()
        .position;

    let bad_type = Mutation::Upsert {
        collection: name("notes"),
        id: id(2),
        properties: json!({ "n": "two" }).as_object().unwrap().clone(),
        vector: None,
        only_if_version: None,
    };
    let wrong_vector = Mutation::Upsert {
        collection: name("notes"),
        id: id(2),
        properties: Default::default(),
        vector: Some(vec![1.0; 3]),
        only_if_version: None,
    };
    let mut resized = schema("notes");
    resized.embedding.dimensions = 3;
    type Expected = fn(&StorageError) -> bool;
    let rejected: Vec<(Vec<Mutation>, Expected)> = vec![
        (vec![upsert("notes", 2, 2), bad_type], |e| {
            matches!(e, StorageError::Object(_))
        }),
        (vec![wrong_vector], |e| matches!(e, StorageError::Object(_))),
        (vec![upsert("notes", 2, 2), upsert("nope", 1, 1)], |e| {
            matches!(e, StorageError::UnknownCollection(_))
        }),
        (vec![Mutation::CreateCollection(Box::new(resized))], |e| {
            matches!(e, StorageError::CollectionExists(_))
        }),
        (vec![delete("nope", 1)], |e| {
            matches!(e, StorageError::UnknownCollection(_))
        }),
        (vec![Mutation::DropCollection(name("nope"))], |e| {
            matches!(e, StorageError::UnknownCollection(_))
        }),
    ];
    for (batch, expected) in rejected {
        let error = writer.commit(batch).await.unwrap_err();
        assert!(expected(&error), "{error:?}");
    }
    assert_eq!(cluster.committed().await.log_position, position);
    writer.partition().read(|state| {
        assert_eq!(state.position(), position);
        assert_eq!(state.count(&name("notes")), 1);
    });
    assert_eq!(
        writer
            .commit(vec![upsert("notes", 2, 2)])
            .await
            .unwrap()
            .position,
        LogPosition(position.0 + 1)
    );
}

#[tokio::test]
async fn a_commit_or_flush_with_nothing_to_do_writes_nothing() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    assert_eq!(writer.flush().await.unwrap(), LogPosition(0));
    assert_eq!(
        writer.commit(vec![]).await.unwrap().position,
        LogPosition(0)
    );
    assert_eq!(cluster.committed().await.manifest, None);

    let position = writer.commit(vec![create("notes")]).await.unwrap().position;
    let unchanged = Mutation::AddProperty {
        collection: name("notes"),
        property: Property::new("n", DataType::Int),
    };
    assert_eq!(
        writer.commit(vec![unchanged]).await.unwrap().position,
        position
    );
    let flushed = writer.flush().await.unwrap();
    let head = cluster.committed().await;
    assert_eq!(writer.flush().await.unwrap(), flushed);
    assert_eq!(cluster.committed().await, head);
}

#[tokio::test]
async fn schema_changes_are_durable() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    let added = Mutation::AddProperty {
        collection: name("notes"),
        property: Property::new("reviewed", DataType::Bool),
    };
    writer.commit(vec![create("notes"), added]).await.unwrap();
    let reviewed = Mutation::Upsert {
        collection: name("notes"),
        id: id(1),
        properties: json!({ "reviewed": true }).as_object().unwrap().clone(),
        vector: None,
        only_if_version: None,
    };
    writer.commit(vec![reviewed]).await.unwrap();
    for flush in [false, true] {
        if flush {
            writer.flush().await.unwrap();
        }
        cluster.open().await.partition().read(|state| {
            assert!(state
                .collection(&name("notes"))
                .unwrap()
                .property("reviewed")
                .is_some());
            assert_eq!(
                state.get(&name("notes"), id(1)).unwrap().object.properties["reviewed"],
                Value::Bool(true)
            );
        });
    }
}

#[tokio::test]
async fn deletes_and_overwrites_hold_across_checkpoints() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![
            create("notes"),
            upsert("notes", 1, 1),
            upsert("notes", 2, 2),
            upsert("notes", 3, 3),
        ])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    writer
        .commit(vec![delete("notes", 1), upsert("notes", 2, 22)])
        .await
        .unwrap();
    writer
        .commit(vec![upsert("notes", 3, 33), delete("notes", 3)])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    writer.commit(vec![upsert("notes", 1, 111)]).await.unwrap();
    writer.commit(vec![delete("notes", 9)]).await.unwrap();

    let expect = |state: &State| {
        assert_eq!(n_of(state, "notes", 1), Some(111));
        assert_eq!(n_of(state, "notes", 2), Some(22));
        assert_eq!(n_of(state, "notes", 3), None);
        assert_eq!(state.count(&name("notes")), 2);
    };
    writer.partition().read(expect);
    cluster.open().await.partition().read(expect);
    writer.flush().await.unwrap();
    cluster.open().await.partition().read(expect);
}

#[tokio::test]
async fn a_dropped_collection_does_not_come_back_with_its_rows() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    writer
        .commit(vec![
            Mutation::DropCollection(name("notes")),
            create("notes"),
            upsert("notes", 3, 3),
        ])
        .await
        .unwrap();

    let expect = |state: &State| {
        assert_eq!(n_of(state, "notes", 1), None);
        assert_eq!(n_of(state, "notes", 2), None);
        assert_eq!(n_of(state, "notes", 3), Some(3));
        assert_eq!(state.count(&name("notes")), 1);
    };
    writer.partition().read(expect);
    cluster.open().await.partition().read(expect);
    writer.flush().await.unwrap();
    cluster.open().await.partition().read(expect);
}

#[tokio::test]
async fn a_follower_catches_up_across_commits_and_checkpoints() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    let follower = cluster.open().await;
    assert_eq!(follower.partition().read(State::position), LogPosition(0));

    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    follower.catch_up(&cluster.committed().await).await.unwrap();
    follower
        .partition()
        .read(|state| assert_eq!(state.count(&name("notes")), 2));

    writer.flush().await.unwrap();
    writer.commit(vec![delete("notes", 1)]).await.unwrap();
    writer.flush().await.unwrap();
    let position = writer
        .commit(vec![upsert("notes", 3, 3)])
        .await
        .unwrap()
        .position;
    assert_eq!(
        follower.catch_up(&cluster.committed().await).await.unwrap(),
        position
    );
    follower.partition().read(|state| {
        assert_eq!(n_of(state, "notes", 1), None);
        assert_eq!(n_of(state, "notes", 2), Some(2));
        assert_eq!(n_of(state, "notes", 3), Some(3));
    });
    assert_eq!(
        follower.catch_up(&cluster.committed().await).await.unwrap(),
        position
    );
}

#[tokio::test]
async fn a_fenced_writer_changes_nothing_and_its_file_is_never_read() {
    let cluster = Cluster::new().await;
    let stalled = cluster.writer().await;
    stalled
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();

    let successor = cluster.writer().await;
    successor
        .commit(vec![upsert("notes", 1, 100)])
        .await
        .unwrap();

    let fenced = stalled
        .commit(vec![upsert("notes", 1, -1), upsert("notes", 2, -2)])
        .await;
    assert!(matches!(
        fenced,
        Err(StorageError::Coordinator(CoordinatorError::Fenced { .. }))
    ));
    assert!(matches!(
        stalled.commit(vec![upsert("notes", 3, 3)]).await,
        Err(StorageError::Closed)
    ));
    assert!(matches!(stalled.flush().await, Err(StorageError::Closed)));
    stalled
        .partition()
        .read(|state| assert_eq!(n_of(state, "notes", 1), Some(1)));

    let position = successor
        .commit(vec![upsert("notes", 4, 4)])
        .await
        .unwrap()
        .position;
    cluster.open().await.partition().read(|state| {
        assert_eq!(state.position(), position);
        assert_eq!(n_of(state, "notes", 1), Some(100));
        assert_eq!(n_of(state, "notes", 2), None);
        assert_eq!(n_of(state, "notes", 4), Some(4));
    });
}

#[tokio::test]
async fn a_lost_commit_response_is_retried_and_an_unknown_outcome_closes_the_writer() {
    let cluster = Cluster::new().await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    unreliable.lose_responses.store(2, Ordering::SeqCst);
    let writer = cluster.writer_on(unreliable.clone()).await;

    let position = writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap()
        .position;
    assert_eq!(cluster.committed().await.log_position, position);
    writer
        .partition()
        .read(|state| assert_eq!(n_of(state, "notes", 1), Some(1)));

    unreliable
        .refuse_commits
        .store(usize::MAX, Ordering::SeqCst);
    let unknown = writer.commit(vec![upsert("notes", 2, 2)]).await;
    assert!(matches!(
        unknown,
        Err(StorageError::Coordinator(CoordinatorError::Backend(_)))
    ));
    unreliable.refuse_commits.store(0, Ordering::SeqCst);
    assert!(matches!(
        writer.commit(vec![upsert("notes", 3, 3)]).await,
        Err(StorageError::Closed)
    ));

    writer
        .partition()
        .read(|state| assert_eq!(n_of(state, "notes", 2), None));
    assert_eq!(cluster.committed().await.log_position, position);
    let reopened = cluster.writer().await;
    reopened.commit(vec![upsert("notes", 2, 20)]).await.unwrap();
    cluster
        .open()
        .await
        .partition()
        .read(|state| assert_eq!(n_of(state, "notes", 2), Some(20)));
}

#[tokio::test]
async fn a_write_the_caller_stopped_waiting_for_closes_the_writer() {
    let cluster = Cluster::new().await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let writer = cluster.writer_on(unreliable.clone()).await;
    writer.commit(vec![create("notes")]).await.unwrap();

    unreliable.hang_after_commit.store(true, Ordering::SeqCst);
    let abandoned = tokio::time::timeout(
        Duration::from_millis(50),
        writer.commit(vec![upsert("notes", 1, 1)]),
    )
    .await;
    assert!(abandoned.is_err());
    unreliable.hang_after_commit.store(false, Ordering::SeqCst);

    let head = cluster.committed().await;
    for batch in [vec![upsert("notes", 2, 2)], vec![], vec![create("notes")]] {
        assert!(matches!(
            writer.commit(batch).await,
            Err(StorageError::Closed)
        ));
    }
    assert!(matches!(writer.flush().await, Err(StorageError::Closed)));
    assert_eq!(cluster.committed().await, head);
    cluster.open().await.partition().read(|state| {
        assert_eq!(n_of(state, "notes", 1), Some(1));
        assert_eq!(n_of(state, "notes", 2), None);
    });
}

#[tokio::test]
async fn a_failed_upload_closes_the_writer() {
    let cluster = Cluster::new().await;
    let store = cluster.observed();
    let (lease, committed) = cluster.lease().await;
    let writer = Writer::open(
        store.clone(),
        cluster.coordinator.clone(),
        lease,
        &committed,
    )
    .await
    .unwrap();
    writer.commit(vec![create("notes")]).await.unwrap();

    store.fail_puts.store(true, Ordering::SeqCst);
    assert!(matches!(
        writer.commit(vec![upsert("notes", 1, 1)]).await,
        Err(StorageError::Blob { .. })
    ));
    store.fail_puts.store(false, Ordering::SeqCst);
    assert!(matches!(
        writer.commit(vec![upsert("notes", 2, 2)]).await,
        Err(StorageError::Closed)
    ));
    cluster
        .open()
        .await
        .partition()
        .read(|state| assert_eq!(state.count(&name("notes")), 0));
}

/// DW-1261. A writer overtaken, whose own state does not hold the row another
/// has written since, is not to answer a delete of it as though it had been
/// asked of the tenant as it is.
#[tokio::test]
async fn an_overtaken_writer_does_not_answer_a_delete_of_a_row_written_since() {
    let cluster = Cluster::new().await;
    let stalled = cluster.writer().await;
    stalled.commit(vec![create("notes")]).await.unwrap();
    let successor = cluster.writer().await;
    successor.commit(vec![upsert("notes", 1, 1)]).await.unwrap();

    let answered = stalled.commit(vec![delete("notes", 1)]).await;

    cluster
        .open()
        .await
        .partition()
        .read(|state| assert_eq!(n_of(state, "notes", 1), Some(1)));
    assert!(
        matches!(
            answered,
            Err(StorageError::Coordinator(CoordinatorError::Fenced { .. }))
        ),
        "{answered:?}"
    );
}

/// DW-1261. The same of a delete-where that matches nothing the overtaken
/// writer holds.
#[tokio::test]
async fn an_overtaken_writer_does_not_answer_a_delete_where_that_matches_nothing_it_holds() {
    let cluster = Cluster::new().await;
    let stalled = cluster.writer().await;
    stalled.commit(vec![create("notes")]).await.unwrap();
    let successor = cluster.writer().await;
    successor.commit(vec![upsert("notes", 1, 1)]).await.unwrap();

    let matching = Mutation::DeleteWhere {
        collection: name("notes"),
        filter: Filter::Gte {
            property: "n".into(),
            value: json!(1),
        },
        limit: None,
    };
    let answered = stalled.commit(vec![matching]).await;

    cluster
        .open()
        .await
        .partition()
        .read(|state| assert_eq!(n_of(state, "notes", 1), Some(1)));
    assert!(
        matches!(
            answered,
            Err(StorageError::Coordinator(CoordinatorError::Fenced { .. }))
        ),
        "{answered:?}"
    );
}

#[tokio::test]
async fn a_write_that_changes_nothing_fails_where_the_coordinator_does_not_answer() {
    let cluster = Cluster::new().await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let writer = cluster.writer_on(unreliable.clone()).await;
    writer.commit(vec![create("notes")]).await.unwrap();

    // Each try is waited for a share of the lease: on the clock, not for real.
    tokio::time::pause();
    unreliable.unread.store(true, Ordering::SeqCst);
    let unanswered = writer.commit(vec![delete("notes", 1)]).await;
    assert!(
        matches!(
            unanswered,
            Err(StorageError::Coordinator(CoordinatorError::Backend(_)))
        ),
        "{unanswered:?}"
    );
    assert_eq!(unreliable.reads.load(Ordering::SeqCst), 3);
    assert!(!writer.is_closed(), "nothing was tried to be committed");

    unreliable.unread.store(false, Ordering::SeqCst);
    let answered = writer.commit(vec![delete("notes", 1)]).await.unwrap();
    assert_eq!(answered.outcomes, [Outcome::Unchanged]);
}

#[tokio::test]
async fn a_group_of_replays_alone_asks_nothing_of_the_coordinator() {
    let cluster = Cluster::new().await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let writer = cluster.writer_on(unreliable.clone()).await;
    writer.commit(vec![create("notes")]).await.unwrap();
    let request = RequestId::generate();
    let named = || Batch {
        request: Some(request),
        mutations: vec![upsert("notes", 1, 1)],
    };
    let commit = |batch| writer.commit_batches(vec![batch], Default::default());
    let made = commit(named()).await.unwrap().pop().unwrap().unwrap();

    let before = unreliable.reads.load(Ordering::SeqCst);
    let again = commit(named()).await.unwrap().pop().unwrap().unwrap();
    assert_eq!(again, made);
    assert_eq!(unreliable.reads.load(Ordering::SeqCst), before);

    // The same write unnamed changes nothing, and is asked about once.
    writer.commit(vec![upsert("notes", 1, 1)]).await.unwrap();
    assert_eq!(unreliable.reads.load(Ordering::SeqCst), before + 1);
}

#[tokio::test]
async fn an_overtaken_writer_does_not_answer_an_unchanged_upsert() {
    let cluster = Cluster::new().await;
    let stalled = cluster.writer().await;
    let first = vec![create("notes"), upsert("notes", 1, 1)];
    stalled.commit(first).await.unwrap();
    let successor = cluster.writer().await;
    successor.commit(vec![upsert("notes", 1, 2)]).await.unwrap();

    let answered = stalled.commit(vec![upsert("notes", 1, 1)]).await;
    assert!(
        matches!(
            answered,
            Err(StorageError::Coordinator(CoordinatorError::Fenced { .. }))
        ),
        "{answered:?}"
    );
    assert!(stalled.is_closed());
    cluster
        .open()
        .await
        .partition()
        .read(|state| assert_eq!(n_of(state, "notes", 1), Some(2)));
}

/// DW-1261. The writer's own flush, and then its own merge, asked for while
/// the coordinator's answer is on its way back: neither lands until the
/// answer has been judged, so neither makes the writer take itself for
/// overtaken. Were the writer not held, the checkpoint would move its head
/// past the one answered.
#[tokio::test]
async fn a_writers_own_checkpoint_does_not_fence_it_as_it_asks_who_is_current() {
    let cluster = Cluster::new().await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let writer = Arc::new(cluster.writer_on(unreliable.clone()).await);
    writer.commit(vec![create("notes")]).await.unwrap();
    writer.flush().await.unwrap();
    for round in 0..4u8 {
        let writes = (0..10).map(|n| upsert("notes", round * 10 + n, i64::from(round)));
        writer.commit(writes.collect()).await.unwrap();
        // The last round is left for the flush below.
        if round < 3 {
            writer.flush().await.unwrap();
        }
    }
    let segments = || async {
        let prefix = Layout(&cluster.key).prefix();
        let listed = cluster.blobs.list(&prefix).await.unwrap();
        listed
            .iter()
            .filter(|file| file.key.ends_with(".segment"))
            .count()
    };

    for merging in [false, true] {
        let gate = Arc::new(Gate::default());
        *unreliable.read_gate.lock().unwrap() = Some(gate.clone());
        let asking = writer.clone();
        let unchanged =
            tokio::spawn(async move { asking.commit(vec![delete("notes", 200)]).await });
        gate.reached.notified().await;

        let (head, built) = (cluster.committed().await, segments().await);
        let checkpointing = writer.clone();
        let checkpoint = tokio::spawn(async move {
            match merging {
                false => checkpointing.flush().await.map(Some),
                true => checkpointing.merge().await,
            }
        });
        // Its segment is built and stored before it waits for the writer.
        while segments().await == built {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!checkpoint.is_finished(), "it did not wait for the writer");
        assert_eq!(cluster.committed().await, head);

        gate.release.notify_one();
        let answered = unchanged.await.unwrap().unwrap();
        assert_eq!(answered.outcomes, [Outcome::Unchanged]);
        assert!(checkpoint.await.unwrap().unwrap().is_some(), "none made");
        assert_ne!(cluster.committed().await.manifest, head.manifest);
        // And with the checkpoint landed, the writer is current still.
        writer.commit(vec![delete("notes", 200)]).await.unwrap();
    }
}

/// DW-1261. A refusal drawn from an overtaken writer's state is no surer
/// than an OK: the collection it does not know has been made since.
#[tokio::test]
async fn an_overtaken_writer_does_not_refuse_from_what_it_holds() {
    let cluster = Cluster::new().await;
    let stalled = cluster.writer().await;
    let successor = cluster.writer().await;
    successor.commit(vec![create("notes")]).await.unwrap();

    let answered = stalled.commit(vec![delete("notes", 1)]).await;
    assert!(
        matches!(
            answered,
            Err(StorageError::Coordinator(CoordinatorError::Fenced { .. }))
        ),
        "{answered:?}"
    );
}

/// DW-1261. A group that commits nothing is asked about once, and each batch
/// has its own answer; a writer overtaken since still tells a replay what was
/// recorded, and nothing else.
#[tokio::test]
async fn a_group_that_commits_nothing_is_asked_about_once_and_answered_batch_by_batch() {
    let cluster = Cluster::new().await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let writer = cluster.writer_on(unreliable.clone()).await;
    writer.commit(vec![create("notes")]).await.unwrap();
    let request = RequestId::generate();
    let named = || Batch {
        request: Some(request),
        mutations: vec![upsert("notes", 1, 1)],
    };
    let commit = |batches| writer.commit_batches(batches, Default::default());
    let made = commit(vec![named()]).await.unwrap().pop().unwrap().unwrap();
    let group = || {
        vec![
            named(),
            Batch::from(vec![delete("notes", 2)]),
            Batch::from(vec![delete("nothing", 2)]),
        ]
    };

    let before = unreliable.reads.load(Ordering::SeqCst);
    let mut current = commit(group()).await.unwrap().into_iter();
    assert_eq!(unreliable.reads.load(Ordering::SeqCst), before + 1);
    assert_eq!(current.next().unwrap().unwrap(), made);
    let unchanged = current.next().unwrap().unwrap();
    assert_eq!(unchanged.outcomes, [Outcome::Unchanged]);
    let refused = current.next().unwrap();
    assert!(
        matches!(refused, Err(StorageError::UnknownCollection(_))),
        "{refused:?}"
    );

    let _successor = cluster.writer().await;
    let mut overtaken = commit(group()).await.unwrap().into_iter();
    assert_eq!(overtaken.next().unwrap().unwrap(), made);
    for answered in overtaken {
        assert!(
            matches!(
                answered,
                Err(StorageError::Coordinator(CoordinatorError::Fenced { .. }))
            ),
            "{answered:?}"
        );
    }
}

/// DW-1261. A commit the writer does not know of, under its own generation.
#[tokio::test]
async fn a_writer_told_of_another_position_does_not_answer_from_what_it_holds() {
    let cluster = Cluster::new().await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let writer = cluster.writer_on(unreliable.clone()).await;
    writer.commit(vec![create("notes")]).await.unwrap();

    *unreliable.committed_once.lock().unwrap() = Some(LogPosition(99));
    let answered = writer.commit(vec![delete("notes", 1)]).await;
    assert!(
        matches!(answered, Err(StorageError::Diverged { .. })),
        "{answered:?}"
    );
    assert!(writer.is_closed());
}

#[tokio::test]
async fn a_writer_of_a_removed_partition_does_not_answer_from_what_it_holds() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    cluster.coordinator.remove(&cluster.key).await.unwrap();

    let answered = writer.commit(vec![delete("notes", 1)]).await;
    assert!(
        matches!(
            answered,
            Err(StorageError::Coordinator(
                CoordinatorError::UnknownPartition(_)
            ))
        ),
        "{answered:?}"
    );
    assert!(writer.is_closed());
}

/// DW-1261. An error that may pass is asked again, as often as a commit is
/// tried; one that does not pass fails the write and leaves the writer open.
#[tokio::test]
async fn asking_who_is_current_is_tried_again_after_an_error() {
    let cluster = Cluster::new().await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let writer = cluster.writer_on(unreliable.clone()).await;
    writer.commit(vec![create("notes")]).await.unwrap();

    let before = unreliable.reads.load(Ordering::SeqCst);
    unreliable.failing_reads.store(1, Ordering::SeqCst);
    let answered = writer.commit(vec![delete("notes", 1)]).await.unwrap();
    assert_eq!(answered.outcomes, [Outcome::Unchanged]);
    assert_eq!(unreliable.reads.load(Ordering::SeqCst), before + 2);

    unreliable.failing_reads.store(3, Ordering::SeqCst);
    let failed = writer.commit(vec![delete("notes", 1)]).await;
    assert!(
        matches!(
            failed,
            Err(StorageError::Coordinator(CoordinatorError::Backend(_)))
        ),
        "{failed:?}"
    );
    assert_eq!(unreliable.reads.load(Ordering::SeqCst), before + 5);
    assert!(!writer.is_closed(), "nothing was tried to be committed");
    writer.commit(vec![delete("notes", 1)]).await.unwrap();
}

/// DW-1261. A stop while the writer only asks who is current: a batch that
/// names no request was not made, and is not answered as though it might have
/// been. One that names a request may have been, by an earlier group.
#[tokio::test]
async fn a_stop_while_asking_who_is_current_leaves_an_unnamed_write_certainly_not_made() {
    let cluster = Cluster::new().await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let writer = Arc::new(cluster.writer_on(unreliable.clone()).await);
    writer.commit(vec![create("notes")]).await.unwrap();
    let commits = GroupCommitter::spawn(writer.clone(), 8, 8);
    let request = RequestId::generate();
    let named = || Batch {
        request: Some(request),
        mutations: vec![upsert("notes", 1, 1)],
    };
    commits
        .submit_batch(named(), Default::default())
        .await
        .unwrap();
    let submit = |batch: Batch| {
        let commits = commits.clone();
        tokio::spawn(async move { commits.submit_batch(batch, Default::default()).await })
    };

    let first = Arc::new(Gate::default());
    *unreliable.read_gate.lock().unwrap() = Some(first.clone());
    let held = submit(vec![delete("notes", 2)].into());
    first.reached.notified().await;
    // Both queue while the writer is asking, and make the next group.
    let replayed = submit(named());
    let unnamed = submit(vec![delete("notes", 2)].into());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let second = Arc::new(Gate::default());
    *unreliable.read_gate.lock().unwrap() = Some(second.clone());
    first.release.notify_one();
    held.await.unwrap().unwrap();
    second.reached.notified().await;
    commits.stop();

    let unnamed = unnamed.await.unwrap();
    assert!(matches!(unnamed, Err(StorageError::Closed)), "{unnamed:?}");
    let replayed = replayed.await.unwrap();
    assert!(
        matches!(replayed, Err(StorageError::Shared(_))),
        "{replayed:?}"
    );
}

/// DW-1261. A stop during a commit leaves its outcome unknown, also where
/// another caller of the same writer was dropped while asking who is current,
/// having begun to ask after the committer's group began to wait for the
/// writer.
#[tokio::test]
async fn a_stop_during_a_commit_is_uncertain_after_an_asking_was_dropped() {
    let cluster = Cluster::new().await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let writer = Arc::new(cluster.writer_on(unreliable.clone()).await);
    writer.commit(vec![create("notes")]).await.unwrap();
    let commits = GroupCommitter::spawn(writer.clone(), 8, 8);
    let unchanged = || {
        let writer = writer.clone();
        tokio::spawn(async move { writer.commit(vec![delete("notes", 2)]).await })
    };

    // One caller holds the writer as it asks. The one to be dropped waits
    // for the writer next, and the committer's group after it.
    let first = Arc::new(Gate::default());
    *unreliable.read_gate.lock().unwrap() = Some(first.clone());
    let holding = unchanged();
    first.reached.notified().await;
    let dropped = unchanged();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let committing = commits.clone();
    let write = tokio::spawn(async move { committing.submit(vec![upsert("notes", 1, 1)]).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let second = Arc::new(Gate::default());
    *unreliable.read_gate.lock().unwrap() = Some(second.clone());
    unreliable.unanswered.store(true, Ordering::SeqCst);
    first.release.notify_one();
    holding.await.unwrap().unwrap();
    second.reached.notified().await;
    dropped.abort();
    assert!(dropped.await.unwrap_err().is_cancelled());
    assert!(!writer.is_closed(), "nothing was tried to be committed");

    while unreliable.asked_unanswered.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    commits.stop();
    let answered = write.await.unwrap();
    assert!(
        matches!(answered, Err(StorageError::Shared(_))),
        "{answered:?}"
    );
}

#[tokio::test]
async fn a_fenced_writer_cannot_checkpoint() {
    let cluster = Cluster::new().await;
    let stalled = cluster.writer().await;
    stalled
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    let successor = cluster.writer().await;
    let head = cluster.committed().await;

    assert!(matches!(
        stalled.flush().await,
        Err(StorageError::Coordinator(CoordinatorError::Fenced { .. }))
    ));
    assert_eq!(cluster.committed().await, head);
    successor.flush().await.unwrap();
    cluster
        .open()
        .await
        .partition()
        .read(|state| assert_eq!(n_of(state, "notes", 1), Some(1)));
}

#[tokio::test]
async fn an_orphan_at_a_committed_position_is_never_read() {
    let cluster = Cluster::new().await;
    let stalled = cluster.writer().await;
    stalled.commit(vec![create("notes")]).await.unwrap();
    let successor = cluster.writer().await;
    let position = successor
        .commit(vec![upsert("notes", 1, 1)])
        .await
        .unwrap()
        .position;
    stalled
        .commit(vec![upsert("notes", 1, -1)])
        .await
        .unwrap_err();

    let orphan = Layout(&cluster.key).log(position, stalled.author());
    cluster
        .blobs
        .get(&orphan)
        .await
        .expect("the fenced writer did upload its file");

    let store = cluster.observed();
    let reopened = cluster.open_on(store.clone()).await.unwrap();
    assert!(!store.fetched().contains(&orphan));
    reopened
        .partition()
        .read(|state| assert_eq!(n_of(state, "notes", 1), Some(1)));
}

#[tokio::test]
async fn a_follower_fetches_only_what_it_does_not_already_hold() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.flush().await.unwrap();

    let store = cluster.observed();
    let follower = cluster.open_on(store.clone()).await.unwrap();
    assert_eq!(
        store.fetched().len(),
        3,
        "a manifest, its segment and the vectors"
    );

    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    follower.catch_up(&cluster.committed().await).await.unwrap();
    assert_eq!(store.fetched().len(), 1, "one log segment");

    writer.flush().await.unwrap();
    writer.commit(vec![upsert("notes", 3, 3)]).await.unwrap();
    writer.flush().await.unwrap();
    follower.catch_up(&cluster.committed().await).await.unwrap();
    assert_eq!(
        store.fetched().len(),
        5,
        "the newest manifest, the two segments it added and their vectors"
    );
    follower
        .partition()
        .read(|state| assert_eq!(state.count(&name("notes")), 3));
}

#[tokio::test]
async fn an_older_reading_of_the_committed_state_is_ignored() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    let before_checkpoint = cluster.committed().await;
    writer.flush().await.unwrap();
    let older = cluster.committed().await;
    let position = writer
        .commit(vec![upsert("notes", 2, 2)])
        .await
        .unwrap()
        .position;

    let follower = cluster.open().await;
    for stale in [&older, &before_checkpoint] {
        assert_eq!(follower.catch_up(stale).await.unwrap(), position);
        follower.partition().read(|state| {
            assert_eq!(state.position(), position);
            assert_eq!(n_of(state, "notes", 2), Some(2));
        });
    }
}

#[tokio::test]
async fn a_follower_of_a_replaced_partition_is_told_to_reopen() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    let follower = cluster.open().await;

    cluster.coordinator.remove(&cluster.key).await.unwrap();
    purge(cluster.coordinator.as_ref(), &cluster.key.tenant).await;
    cluster.coordinator.register(&cluster.key).await.unwrap();
    let replacement = cluster.writer().await;
    assert!(matches!(
        follower.catch_up(&cluster.committed().await).await,
        Err(StorageError::Diverged { .. })
    ));
    replacement.commit(vec![create("other")]).await.unwrap();
    assert!(matches!(
        follower.catch_up(&cluster.committed().await).await,
        Err(StorageError::Diverged { .. })
    ));
    follower
        .partition()
        .read(|state| assert_eq!(n_of(state, "notes", 1), Some(1)));
}

#[tokio::test]
async fn a_checkpoint_is_written_for_schema_only_history_and_holds_no_empty_segment() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    writer.commit(vec![upsert("notes", 1, 1)]).await.unwrap();
    writer
        .commit(vec![
            Mutation::DropCollection(name("notes")),
            create("other"),
        ])
        .await
        .unwrap();
    let position = writer.flush().await.unwrap();

    let head = cluster.committed().await.manifest.unwrap().0;
    let manifest: Manifest = format::decode(
        &head,
        Kind::Manifest,
        &cluster.blobs.get(&head).await.unwrap(),
    )
    .unwrap();
    assert_eq!(manifest.position, position);
    assert_eq!(manifest.segments, vec![]);
    assert_eq!(manifest.collections.len(), 1);
    cluster.open().await.partition().read(|state| {
        assert!(state.collection(&name("notes")).is_none());
        assert!(state.collection(&name("other")).is_some());
    });
}

#[tokio::test]
async fn files_are_read_from_the_store_once_and_a_damaged_cache_entry_is_refetched() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();

    let dir = tempfile::tempdir().unwrap();
    let store = cluster.observed();
    let cached: Arc<dyn Blobs> = Arc::new(CachedBlobs::new(store.clone(), dir.path()));
    let count = |follower: Follower| {
        follower
            .partition()
            .read(|state| state.count(&name("notes")))
    };

    assert_eq!(count(cluster.open_on(cached.clone()).await.unwrap()), 2);
    assert_eq!(
        store.fetched().len(),
        4,
        "a log segment, a manifest, a segment and its vectors"
    );
    assert_eq!(count(cluster.open_on(cached.clone()).await.unwrap()), 2);
    assert_eq!(store.fetched(), Vec::<String>::new());

    let head = cluster.committed().await.manifest.unwrap().0;
    std::fs::write(dir.path().join(&head), b"").unwrap();
    assert_eq!(count(cluster.open_on(cached.clone()).await.unwrap()), 2);
    assert_eq!(store.fetched(), vec![head]);
    assert_eq!(count(cluster.open_on(cached).await.unwrap()), 2);
    assert_eq!(store.fetched(), Vec::<String>::new());
}

#[tokio::test]
async fn the_cache_never_reads_or_writes_outside_its_directory() {
    let outside = tempfile::tempdir().unwrap();
    let dir = outside.path().join("cache");
    let store: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    let cached = CachedBlobs::new(store.clone(), &dir);
    let frame = format::encode(
        Kind::Segment,
        &SegmentFile {
            position: LogPosition(1),
            rows: vec![],
            tombstones: vec![],
        },
    )
    .unwrap();
    std::fs::write(outside.path().join("secret"), &frame).unwrap();

    assert!(matches!(
        cached.get("../secret").await,
        Err(StorageError::Missing { .. })
    ));
    let absolute = outside.path().join("secret");
    assert!(cached.get(absolute.to_str().unwrap()).await.is_err());
    cached.put("a/../../planted", frame.clone()).await.unwrap();
    assert!(!outside.path().join("planted").exists());

    cached.put("a/b", frame).await.unwrap();
    for alias in ["a/./b", "a//b", "a/b/", "./a/b"] {
        let through_cache = cached.get(alias).await.is_ok();
        assert_eq!(through_cache, store.get(alias).await.is_ok(), "{alias}");
    }
}

#[tokio::test]
async fn a_writer_reopened_on_a_live_lease_cannot_replace_a_commit_that_landed_late() {
    let cluster = Cluster::new().await;
    let unreliable = Arc::new(Unreliable::over(cluster.coordinator.clone()));
    let (lease, committed) = cluster.lease().await;
    let first = Writer::open(
        cluster.blobs.clone(),
        unreliable.clone(),
        lease.clone(),
        &committed,
    )
    .await
    .unwrap();
    first.commit(vec![create("notes")]).await.unwrap();

    unreliable
        .refuse_commits
        .store(usize::MAX, Ordering::SeqCst);
    first
        .commit(vec![upsert("notes", 1, 111)])
        .await
        .unwrap_err();
    unreliable.refuse_commits.store(0, Ordering::SeqCst);

    let before = cluster.committed().await;
    let position = before.log_position.next().unwrap();
    let late = Layout(&cluster.key).log(position, first.author());
    let second = Writer::open(
        cluster.blobs.clone(),
        unreliable.clone(),
        lease.clone(),
        &before,
    )
    .await
    .unwrap();
    assert_ne!(Layout(&cluster.key).log(position, second.author()), late);

    let landed = Commit {
        after: None,
        log_position: position,
        manifest: Some(ManifestRef(late.clone())),
        restore: None,
        adopting: None,
    };
    cluster.coordinator.commit(&lease, landed).await.unwrap();
    let follower = cluster.open().await;

    assert!(matches!(
        second
            .commit(vec![upsert("notes", 1, 222), upsert("notes", 2, 2)])
            .await,
        Err(StorageError::Coordinator(
            CoordinatorError::Regressed { .. }
        ))
    ));
    assert_eq!(cluster.committed().await.manifest, Some(ManifestRef(late)));
    for copy in [follower, cluster.open().await] {
        copy.partition().read(|state| {
            assert_eq!(n_of(state, "notes", 1), Some(111));
            assert_eq!(n_of(state, "notes", 2), None);
        });
    }
}

#[tokio::test]
async fn a_reading_from_a_removed_history_is_ignored_even_when_it_is_further_along() {
    let cluster = Cluster::new().await;
    let removed = cluster.writer().await;
    removed
        .commit(vec![create("old"), upsert("old", 1, 1)])
        .await
        .unwrap();
    removed.flush().await.unwrap();
    removed.commit(vec![upsert("old", 2, 2)]).await.unwrap();
    let old = cluster.committed().await;

    cluster.coordinator.remove(&cluster.key).await.unwrap();
    purge(cluster.coordinator.as_ref(), &cluster.key.tenant).await;
    cluster.coordinator.register(&cluster.key).await.unwrap();
    let writer = cluster.writer().await;
    let position = writer.commit(vec![create("notes")]).await.unwrap().position;
    assert!(position < old.log_position);

    let follower = cluster.open().await;
    assert_eq!(follower.catch_up(&old).await.unwrap(), position);
    follower
        .partition()
        .read(|state| assert!(state.collection(&name("old")).is_none()));

    let next = writer
        .commit(vec![upsert("notes", 1, 1)])
        .await
        .unwrap()
        .position;
    assert_eq!(
        follower.catch_up(&cluster.committed().await).await.unwrap(),
        next
    );
    follower
        .partition()
        .read(|state| assert_eq!(n_of(state, "notes", 1), Some(1)));
}

#[tokio::test]
async fn a_removed_history_is_never_adopted_before_anyone_takes_a_new_lease() {
    let cluster = Cluster::new().await;
    let removed = cluster.writer().await;
    removed
        .commit(vec![create("old"), upsert("old", 1, 1)])
        .await
        .unwrap();
    removed.commit(vec![upsert("old", 2, 2)]).await.unwrap();
    let old = cluster.committed().await;
    let holding_old = cluster.open().await;

    cluster.coordinator.remove(&cluster.key).await.unwrap();
    purge(cluster.coordinator.as_ref(), &cluster.key.tenant).await;
    cluster.coordinator.register(&cluster.key).await.unwrap();
    let registered = cluster.committed().await;
    assert!(registered.generation > old.generation);

    let fresh = cluster.open().await;
    assert_eq!(fresh.catch_up(&old).await.unwrap(), LogPosition(0));
    fresh
        .partition()
        .read(|state| assert!(state.collection(&name("old")).is_none()));

    assert!(matches!(
        holding_old.catch_up(&registered).await,
        Err(StorageError::Diverged { .. })
    ));
}

#[tokio::test]
async fn a_log_that_reuses_a_dropped_collection_id_is_refused() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    writer
        .commit(vec![Mutation::DropCollection(name("notes"))])
        .await
        .unwrap();

    let head = cluster.committed().await;
    let position = head.log_position.next().unwrap();
    let key = Layout(&cluster.key).log(position, &forger());
    let reusing = LogSegment {
        position,
        prev: head.manifest.map(|head| head.0),
        ops: vec![format::Op::CreateCollection {
            id: CollectionId(0),
            schema: Box::new(schema("notes")),
        }],
        answered: Vec::new(),
    };
    let forgery = vec![(key.clone(), format::encode(Kind::Log, &reusing).unwrap())];
    assert!(matches!(
        forged(&cluster, forgery, position.0).await,
        Err(StorageError::Corrupt { key: k, .. }) if k == key
    ));
}

/// A partition whose committed head is a hand-made file.
async fn forged(
    cluster: &Cluster,
    files: Vec<(String, Bytes)>,
    position: u64,
) -> vellev_storage::Result<Follower> {
    for (key, frame) in &files {
        cluster.blobs.put(key, frame.clone()).await.unwrap();
    }
    let committed = Committed {
        log_position: LogPosition(position),
        manifest: files.last().map(|(key, _)| ManifestRef(key.clone())),
        ..cluster.committed().await
    };
    Follower::open(cluster.key.clone(), cluster.blobs.clone(), &committed).await
}

fn forger() -> Author {
    Author {
        generation: Generation(1),
        writer: uuid::Uuid::nil(),
    }
}

fn manifest_of(segments: Vec<SegmentMeta>) -> Manifest {
    Manifest {
        position: LogPosition(1),
        prev: None,
        next_collection_id: 1,
        collections: vec![(CollectionId(0), schema("notes"))],
        left_out: Vec::new(),
        segments,
        replay: Vec::new(),
        replay_after: LogPosition(0),
        answered: Vec::new(),
    }
}

#[tokio::test]
async fn a_history_that_loops_or_skips_a_position_is_refused() {
    let cluster = Cluster::new().await;
    let key = |position| Layout(&cluster.key).log(LogPosition(position), &forger());
    let log = |position, prev: Option<String>| {
        format::encode(
            Kind::Log,
            &LogSegment {
                position: LogPosition(position),
                prev,
                ops: vec![],
                answered: Vec::new(),
            },
        )
        .unwrap()
    };

    let looping = vec![(key(1), log(1, Some(key(1))))];
    assert!(matches!(
        forged(&cluster, looping, 1).await,
        Err(StorageError::Corrupt { key: k, .. }) if k == key(1)
    ));

    let ending_early = vec![(key(3), log(3, None))];
    assert!(matches!(
        forged(&cluster, ending_early, 3).await,
        Err(StorageError::Corrupt { key: k, .. }) if k == key(3)
    ));

    let headless = Committed {
        log_position: LogPosition(4),
        ..cluster.committed().await
    };
    assert!(matches!(
        Follower::open(cluster.key.clone(), cluster.blobs.clone(), &headless).await,
        Err(StorageError::Corrupt { .. })
    ));

    let skipping = vec![(key(1), log(1, None)), (key(3), log(3, Some(key(1))))];
    assert!(matches!(
        forged(&cluster, skipping, 3).await,
        Err(StorageError::Corrupt { key: k, .. }) if k == key(1)
    ));

    let mislabelled = vec![(key(2), log(2, None))];
    assert!(matches!(
        forged(&cluster, mislabelled, 5).await,
        Err(StorageError::Corrupt { key: k, .. }) if k == key(2)
    ));
}

#[tokio::test]
async fn a_checkpoint_that_contradicts_itself_is_refused() {
    let cluster = Cluster::new().await;
    let layout = Layout(&cluster.key);
    let segment_key = layout.segment(LogPosition(1), &forger());
    let manifest_key = layout.manifest(LogPosition(1), &forger());
    let row = |object: u8| Row {
        collection: CollectionId(0),
        object: vellev_core::Object {
            id: id(object),
            properties: Default::default(),
            vector: None,
        },
    };
    let segment = |rows: Vec<Row>| {
        format::encode(
            Kind::Segment,
            &SegmentFile {
                position: LogPosition(1),
                rows,
                tombstones: vec![],
            },
        )
        .unwrap()
    };
    let listing = |key: &str, rows: u64| {
        format::encode(
            Kind::Manifest,
            &manifest_of(vec![SegmentMeta {
                key: key.into(),
                rows,
                tombstones: 0,
                index: None,
                vectors: None,
                probes: vec![],
            }]),
        )
        .unwrap()
    };
    let refused = |files: Vec<(String, Bytes)>| async {
        match forged(&cluster, files, 1).await {
            Err(StorageError::Corrupt { key, .. }) => key,
            other => panic!("{other:?}"),
        }
    };

    let repeated = vec![
        (segment_key.clone(), segment(vec![row(1), row(1)])),
        (manifest_key.clone(), listing(&segment_key, 2)),
    ];
    assert_eq!(refused(repeated).await, segment_key);

    let miscounted = vec![
        (segment_key.clone(), segment(vec![row(1)])),
        (manifest_key.clone(), listing(&segment_key, 2)),
    ];
    assert_eq!(refused(miscounted).await, segment_key);

    for foreign in [
        "tenant-b/0/segment/1.segment",
        "tenant-a/0/../../tenant-b/0/segment/1.segment",
        "tenant-a/0//x",
        "tenant-a/0/./x",
    ] {
        let trespassing = vec![(manifest_key.clone(), listing(foreign, 0))];
        assert_eq!(refused(trespassing).await, foreign);
    }

    let mut duplicate_ids = manifest_of(vec![]);
    duplicate_ids
        .collections
        .push((CollectionId(0), schema("other")));
    let duplicated = vec![(
        manifest_key.clone(),
        format::encode(Kind::Manifest, &duplicate_ids).unwrap(),
    )];
    assert_eq!(refused(duplicated).await, manifest_key);

    let mut reusable_id = manifest_of(vec![]);
    reusable_id.next_collection_id = 0;
    let reusable = vec![(
        manifest_key.clone(),
        format::encode(Kind::Manifest, &reusable_id).unwrap(),
    )];
    assert_eq!(refused(reusable).await, manifest_key);
}

#[tokio::test]
async fn a_damaged_or_missing_file_stops_recovery_with_its_name() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    writer.flush().await.unwrap();
    writer.commit(vec![upsert("notes", 2, 2)]).await.unwrap();
    writer.commit(vec![upsert("notes", 3, 3)]).await.unwrap();

    let store = cluster.observed();
    cluster.open_on(store.clone()).await.unwrap();
    let files = store.fetched();
    assert_eq!(
        files.len(),
        5,
        "two log segments, a manifest, a segment and its vectors"
    );

    for file in &files {
        let healthy = cluster.blobs.get(file).await.unwrap();
        let mut damaged = healthy.to_vec();
        *damaged.last_mut().unwrap() ^= 0xff;
        cluster.blobs.put(file, Bytes::from(damaged)).await.unwrap();
        assert!(
            matches!(cluster.open_on(cluster.blobs.clone()).await, Err(StorageError::Corrupt { key, .. }) if key == *file),
            "{file}"
        );
        cluster.blobs.put(file, healthy).await.unwrap();
    }
    cluster.open().await;

    let empty: Arc<dyn Blobs> = Arc::new(ObjectBlobs::new(Arc::new(InMemory::new())));
    assert!(matches!(
        cluster.open_on(empty).await,
        Err(StorageError::Missing { key }) if key == files[0]
    ));
}

const COLLECTIONS: [&str; 2] = ["a", "b"];
const IDS: u8 = 5;

#[derive(Debug, Clone)]
enum Change {
    Create(usize),
    Drop(usize),
    Upsert(usize, u8, i64),
    Insert(usize, u8, i64),
    Increment(usize, u8, i64),
    Delete(usize, u8),
    /// Delete every row whose `n` is at least this.
    DeleteFrom(usize, i64),
}

#[derive(Debug, Clone)]
enum Action {
    Commit(Vec<Change>),
    Rejected(Vec<Change>),
    Flush,
    /// A flush with a commit made while it builds.
    FlushWhile(Vec<Change>),
    Merge,
    Restart,
    Takeover,
    Follow,
    FollowStale(usize),
}

/// Per collection, each row's `n` and the `n` its vector was written with:
/// an increment changes the first and leaves the second.
type Model = BTreeMap<&'static str, BTreeMap<u8, (i64, i64)>>;

impl Change {
    fn mutation(&self) -> Mutation {
        match *self {
            Change::Create(c) => create(COLLECTIONS[c]),
            Change::Drop(c) => Mutation::DropCollection(name(COLLECTIONS[c])),
            Change::Upsert(c, object, n) => upsert(COLLECTIONS[c], object, n),
            Change::Insert(c, object, n) => match upsert(COLLECTIONS[c], object, n) {
                Mutation::Upsert {
                    collection,
                    id,
                    properties,
                    vector,
                    only_if_version: None,
                } => Mutation::Insert {
                    collection,
                    id,
                    properties,
                    vector,
                },
                other => other,
            },
            Change::Increment(c, object, by) => Mutation::Increment {
                collection: name(COLLECTIONS[c]),
                id: id(object),
                property: "n".into(),
                by: by as f64,
            },
            Change::Delete(c, object) => delete(COLLECTIONS[c], object),
            // With a limit far above what the few rows there are come to,
            // so that a batch may hold several.
            Change::DeleteFrom(c, least) => Mutation::DeleteWhere {
                limit: Some(256),
                collection: name(COLLECTIONS[c]),
                filter: Filter::Gte {
                    property: "n".into(),
                    value: json!(least),
                },
            },
        }
    }

    /// The change that has to come first for this one to be valid, if any.
    fn prerequisite(&self, model: &Model) -> Option<Change> {
        let rows = |c: usize| model.get(COLLECTIONS[c]);
        match *self {
            Change::Create(c) => rows(c).map(|_| Change::Drop(c)),
            Change::Drop(c)
            | Change::Upsert(c, ..)
            | Change::Delete(c, _)
            | Change::DeleteFrom(c, _) => rows(c).is_none().then_some(Change::Create(c)),
            Change::Insert(c, object, _) => match rows(c) {
                None => Some(Change::Create(c)),
                Some(rows) => rows
                    .contains_key(&object)
                    .then_some(Change::Delete(c, object)),
            },
            Change::Increment(c, object, _) => match rows(c) {
                None => Some(Change::Create(c)),
                Some(rows) => (!rows.contains_key(&object)).then_some(Change::Upsert(c, object, 0)),
            },
        }
    }

    /// Apply the change to the model and say whether storage logs anything
    /// for it: a change that leaves the row as it was is valid and not logged.
    fn applied(&self, model: &mut Model) -> bool {
        match *self {
            Change::Create(c) => {
                model.insert(COLLECTIONS[c], BTreeMap::new());
                true
            }
            Change::Drop(c) => {
                model.remove(COLLECTIONS[c]);
                true
            }
            Change::Upsert(c, object, n) | Change::Insert(c, object, n) => {
                model
                    .get_mut(COLLECTIONS[c])
                    .unwrap()
                    .insert(object, (n, n))
                    != Some((n, n))
            }
            Change::Increment(c, object, by) => {
                let rows = model.get_mut(COLLECTIONS[c]).unwrap();
                rows.get_mut(&object).unwrap().0 += by;
                by != 0
            }
            Change::Delete(c, object) => model
                .get_mut(COLLECTIONS[c])
                .unwrap()
                .remove(&object)
                .is_some(),
            Change::DeleteFrom(c, least) => {
                let rows = model.get_mut(COLLECTIONS[c]).unwrap();
                let before = rows.len();
                rows.retain(|_, (n, _)| *n < least);
                rows.len() < before
            }
        }
    }
}

/// Make every change valid for the model it meets by putting what it needs
/// in front of it, so that generated histories spend their time writing rows
/// rather than being rejected. Returns the batch and whether it logs anything.
fn valid_batch(changes: Vec<Change>, model: &mut Model) -> (Vec<Change>, bool) {
    let mut logged = false;
    let mut batch = Vec::new();
    for change in changes {
        while let Some(first) = change.prerequisite(model) {
            logged |= first.applied(model);
            batch.push(first);
        }
        logged |= change.applied(model);
        batch.push(change);
    }
    (batch, logged)
}

fn change() -> impl Strategy<Value = Change> {
    let collection = || 0..COLLECTIONS.len();
    prop_oneof![
        1 => collection().prop_map(Change::Create),
        1 => collection().prop_map(Change::Drop),
        8 => (collection(), 0..IDS, -3i64..4).prop_map(|(c, o, n)| Change::Upsert(c, o, n)),
        3 => (collection(), 0..IDS, -3i64..4).prop_map(|(c, o, n)| Change::Insert(c, o, n)),
        4 => (collection(), 0..IDS, -3i64..4).prop_map(|(c, o, n)| Change::Increment(c, o, n)),
        5 => (collection(), 0..IDS).prop_map(|(c, o)| Change::Delete(c, o)),
        2 => (collection(), -3i64..5).prop_map(|(c, least)| Change::DeleteFrom(c, least)),
    ]
}

fn action() -> impl Strategy<Value = Action> {
    let changes = || prop::collection::vec(change(), 1..5);
    prop_oneof![
        10 => changes().prop_map(Action::Commit),
        1 => changes().prop_map(Action::Rejected),
        4 => Just(Action::Flush),
        3 => changes().prop_map(Action::FlushWhile),
        2 => Just(Action::Merge),
        2 => Just(Action::Restart),
        2 => Just(Action::Takeover),
        3 => Just(Action::Follow),
        1 => any::<usize>().prop_map(Action::FollowStale),
    ]
}

fn assert_matches_model(state: &State, model: &Model, context: &str) {
    for collection in COLLECTIONS {
        let expected = model.get(collection);
        assert_eq!(
            state.collection(&name(collection)).is_some(),
            expected.is_some(),
            "{context}"
        );
        let empty = BTreeMap::new();
        let expected = expected.unwrap_or(&empty);
        for object in 0..IDS {
            assert_eq!(
                n_of(state, collection, object),
                expected.get(&object).map(|(n, _)| *n),
                "{context}"
            );
        }
        let scanned: BTreeSet<ObjectId> = state.scan(&name(collection)).map(|o| o.id()).collect();
        assert_eq!(
            scanned,
            expected.keys().map(|object| id(*object)).collect(),
            "{context}"
        );
        assert_eq!(state.count(&name(collection)), expected.len(), "{context}");
    }
    assert_eq!(state.collections().count(), model.len(), "{context}");
    for (collection, rows) in model {
        for wanted in -3i64..4 {
            let filter = Filter::Gte {
                property: "n".into(),
                value: json!(wanted),
            };
            let mut selected: Vec<ObjectId> = state
                .select(&name(collection), &filter)
                .unwrap()
                .iter()
                .map(|o| o.id())
                .collect();
            selected.sort_unstable();
            let expected: Vec<ObjectId> = rows
                .iter()
                .filter(|(_, (n, _))| *n >= wanted)
                .map(|(object, _)| id(*object))
                .collect();
            assert_eq!(
                selected, expected,
                "{context}: n >= {wanted} in {collection}"
            );
        }
    }
}

async fn run(actions: Vec<Action>) {
    let cluster = Cluster::new().await;
    let mut writer = cluster.writer().await;
    let follower = cluster.open().await;
    let mut model = Model::new();
    let mut readings: Vec<Committed> = Vec::new();

    for (step, action) in actions.into_iter().enumerate() {
        let context = format!("step {step}: {action:?}");
        match action {
            Action::Commit(changes) => {
                let (batch, logged) = valid_batch(changes, &mut model);
                let before = writer.partition().read(State::position);
                let expected = if logged {
                    before.next().unwrap()
                } else {
                    before
                };
                let receipt = writer
                    .commit(batch.iter().map(Change::mutation).collect())
                    .await;
                assert_eq!(receipt.unwrap().position, expected, "{context}");
            }
            Action::FlushWhile(changes) => {
                let (batch, _) = valid_batch(changes, &mut model);
                let (flushed, committed) = tokio::join!(
                    writer.flush(),
                    writer.commit(batch.iter().map(Change::mutation).collect())
                );
                flushed.unwrap();
                committed.unwrap();
            }
            Action::Rejected(changes) => {
                let (batch, _) = valid_batch(changes, &mut model.clone());
                let mutations = batch
                    .iter()
                    .map(Change::mutation)
                    .chain([upsert("missing", 0, 0)]);
                assert!(
                    matches!(
                        writer.commit(mutations.collect()).await,
                        Err(StorageError::UnknownCollection(_))
                    ),
                    "{context}"
                );
            }
            Action::Flush => {
                writer.flush().await.unwrap();
            }
            Action::Merge => {
                writer.merge().await.unwrap();
            }
            Action::Restart => writer = cluster.writer().await,
            Action::Takeover => {
                let stalled = std::mem::replace(&mut writer, cluster.writer().await);
                let attempt = stalled.commit(vec![create("fence_probe")]).await;
                assert!(
                    matches!(
                        attempt,
                        Err(StorageError::Coordinator(CoordinatorError::Fenced { .. }))
                    ),
                    "{context}: {attempt:?}"
                );
            }
            Action::Follow => {
                let committed = cluster.committed().await;
                follower.catch_up(&committed).await.unwrap();
                follower
                    .partition()
                    .read(|state| assert_matches_model(state, &model, &context));
                readings.push(committed);
            }
            Action::FollowStale(pick) => {
                if let Some(stale) = readings.get(pick % readings.len().max(1)) {
                    let position = follower.partition().read(State::position);
                    assert_eq!(
                        follower.catch_up(stale).await.unwrap(),
                        position,
                        "{context}"
                    );
                }
            }
        }
        writer
            .partition()
            .read(|state| assert_matches_model(state, &model, &context));
        assert_eq!(
            writer.partition().read(State::position),
            cluster.committed().await.log_position
        );
    }

    cluster
        .open()
        .await
        .partition()
        .read(|state| assert_matches_model(state, &model, "reopened at the end"));
    follower.catch_up(&cluster.committed().await).await.unwrap();
    follower
        .partition()
        .read(|state| assert_matches_model(state, &model, "follower at the end"));
}

proptest! {
    #![proptest_config(ProptestConfig {
        // Beside the test, where CI keeps it, and said so: proptest looks for
        // a lib.rs above an integration test by default, finds none, and
        // falls back here with a warning.
        failure_persistence: Some(Box::new(
            proptest::test_runner::FileFailurePersistence::WithSource("proptest-regressions"),
        )),
        ..ProptestConfig::with_cases(256)
    })]

    #[test]
    fn any_history_of_commits_flushes_restarts_and_takeovers_matches_a_plain_map(
        actions in prop::collection::vec(action(), 1..60)
    ) {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(run(actions));
    }
}

#[tokio::test]
async fn a_copy_never_follows_into_a_tenant_registered_again_even_past_where_it_was() {
    let cluster = Cluster::new().await;
    let removed = cluster.writer().await;
    removed
        .commit(vec![create("old"), upsert("old", 1, 1)])
        .await
        .unwrap();
    let holding_old = cluster.open().await;

    cluster.coordinator.remove(&cluster.key).await.unwrap();
    purge(cluster.coordinator.as_ref(), &cluster.key.tenant).await;
    cluster.coordinator.register(&cluster.key).await.unwrap();
    let writer = cluster.writer().await;
    writer.commit(vec![create("notes")]).await.unwrap();
    for n in 0..4 {
        writer.commit(vec![upsert("notes", n, 1)]).await.unwrap();
    }
    writer.flush().await.unwrap();
    let registered = cluster.committed().await;
    assert!(registered.log_position > holding_old.partition().read(State::position));

    assert!(matches!(
        holding_old.catch_up(&registered).await,
        Err(StorageError::Diverged { .. })
    ));
    holding_old
        .partition()
        .read(|state| assert!(state.collection(&name("notes")).is_none()));
}

#[tokio::test]
async fn the_cache_forgets_a_tenant_whole_and_nothing_else() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![create("notes"), upsert("notes", 1, 1)])
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let cached = CachedBlobs::new(cluster.blobs.clone(), dir.path());
    let listed = cluster.blobs.list("tenant-a/").await.unwrap();
    for file in &listed {
        cached.get(&file.key).await.unwrap();
    }
    let other = dir.path().join("tenant-b/kept");
    std::fs::create_dir_all(other.parent().unwrap()).unwrap();
    std::fs::write(&other, b"kept").unwrap();

    cached.forget_local("tenant-a/").await.unwrap();
    assert!(!dir.path().join("tenant-a").exists());
    assert!(other.exists(), "another tenant's copies stay");
    for file in &listed {
        cached.get(&file.key).await.unwrap();
    }
    cached.forget_local("../").await.unwrap();
    assert!(dir.path().exists(), "nothing outside is touched");
}
