//! PR 12's rules for what a node records for the step-3 bench: its opens,
//! the writer's entry a copy was asked beside, and its let-goes.

use std::sync::Arc;
use std::time::Duration;

use object_store::memory::InMemory;
use vellev_core::{NodeId, TenantId};
use vellev_embed::Embedders;
use vellev_storage::blobs::ObjectBlobs;
use vellev_storage::coordinator::MemoryCoordinator;
use vellev_storage::timings::{EntryState, OpenKind, OpenOutcome, Record};

use crate::{Node, OpeningHeld, Settings};

fn node(settings: impl FnOnce(Settings) -> Settings) -> Node {
    let node = Node::new(
        Arc::new(MemoryCoordinator::default()),
        Arc::new(ObjectBlobs::new(Arc::new(InMemory::new()))),
        Arc::new(Embedders::new(vellev_embed::Settings::default())),
        settings(Settings::new(NodeId::generate("node"))),
    );
    node.timings().keep_events(true);
    node
}

fn acme() -> TenantId {
    TenantId::new("acme").unwrap()
}

/// The writer's entry each copy's open was begun beside, of `records`.
fn beside(records: &[Record]) -> Vec<Option<EntryState>> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::OpenStarted {
                kind: OpenKind::Copy,
                writer,
                ..
            } => Some(*writer),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_writer_s_open_is_recorded_with_its_start_and_end() {
    let node = node(|settings| settings);
    node.create_tenant(&acme()).await.unwrap();
    drop(node.tenant(&acme()).await.unwrap());
    let records = node.timings().drain_records();
    assert!(
        matches!(
            records.as_slice(),
            [
                Record::OpenStarted {
                    kind: OpenKind::Writer,
                    ..
                },
                Record::OpenEnded {
                    kind: OpenKind::Writer,
                    outcome: OpenOutcome::Opened,
                    ..
                }
            ]
        ),
        "{records:?}"
    );
}

/// Beside no writer, beside one open, and beside one closing.
#[tokio::test]
async fn a_copy_s_open_says_what_writer_s_entry_it_was_asked_beside() {
    let node = node(|settings| settings);
    node.create_tenant(&acme()).await.unwrap();
    let written = node.tenant(&acme()).await.unwrap();
    written.flush().await.unwrap();
    node.timings().drain_records();
    drop(node.copy_of(&acme()).await.unwrap());
    assert_eq!(
        beside(&node.timings().drain_records()),
        [Some(EntryState::Open)]
    );
    for (closing, expected) in [(true, Some(EntryState::Closing)), (false, None)] {
        let node = self::node(|settings| settings);
        node.create_tenant(&acme()).await.unwrap();
        drop(node.tenant(&acme()).await.unwrap());
        node.0.opened().tenants.remove(&acme());
        let _closing = closing.then(|| node.0.closing(&acme()));
        node.timings().drain_records();
        drop(node.copy_of(&acme()).await.unwrap());
        assert_eq!(beside(&node.timings().drain_records()), [expected]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_copy_asked_while_the_writer_opens_says_so() {
    let node = node(|settings| settings);
    node.create_tenant(&acme()).await.unwrap();
    node.hold_openings(OpeningHeld::Waiting);
    let opening = tokio::spawn({
        let node = node.clone();
        async move { node.tenant(&acme()).await.map(drop) }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    let _ = node.copy_of(&acme()).await;
    assert_eq!(
        beside(&node.timings().drain_records()),
        [Some(EntryState::Opening)]
    );
    node.hold_openings(OpeningHeld::Not);
    opening.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_let_go_is_recorded_with_no_merge_where_there_was_none() {
    let node = node(|settings| Settings {
        tenant_idle: Duration::ZERO,
        ..settings
    });
    node.create_tenant(&acme()).await.unwrap();
    drop(node.tenant(&acme()).await.unwrap());
    node.timings().drain_records();
    node.sweep_now().await;
    let let_go: Vec<Record> = node
        .timings()
        .drain_records()
        .into_iter()
        .filter(|record| matches!(record, Record::LetGo { .. }))
        .collect();
    assert!(
        matches!(
            let_go.as_slice(),
            [Record::LetGo {
                merge: None,
                stopped: false,
                ..
            }]
        ),
        "{let_go:?}"
    );
    assert!(!node.0.opened().closing.has(&acme()), "still closing");
}

#[tokio::test]
async fn nothing_is_recorded_while_no_bench_keeps_records() {
    let node = node(|settings| Settings {
        tenant_idle: Duration::ZERO,
        ..settings
    });
    node.timings().keep_events(false);
    node.create_tenant(&acme()).await.unwrap();
    let written = node.tenant(&acme()).await.unwrap();
    written.flush().await.unwrap();
    drop(node.copy_of(&acme()).await.unwrap());
    drop(written);
    node.sweep_now().await;
    assert_eq!(node.timings().drain_records(), []);
}
