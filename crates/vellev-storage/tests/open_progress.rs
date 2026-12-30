//! What an open's account counts it as getting on by (DW-1052).

use std::sync::Arc;

use vellev_storage::account::Account;
use vellev_storage::blobs::{Blobs, ObjectBlobs};
use vellev_storage::Transfers;

/// A file that goes up in parts, or comes down in ranges, counts each: one
/// large file on a slow store is not taken to have stopped.
#[tokio::test]
async fn each_part_and_range_counts_as_getting_on() {
    let store = Arc::new(object_store::memory::InMemory::new());
    let blobs = ObjectBlobs::new(store).transferring(Transfers {
        part_bytes: 1024,
        ..Transfers::default()
    });
    let account = Account::new();
    let file = bytes::Bytes::from(vec![7; 8 * 1024]);
    account
        .of(blobs.put("parts/file", file.clone()))
        .await
        .unwrap();
    let up = account.steps();
    assert!(up >= 8, "{up}");
    let came = account.of(blobs.get("parts/file")).await.unwrap();
    assert_eq!(came, file);
    let down = account.steps() - up;
    assert!(down >= 8, "{down}");
}

/// Asking a file's size counts too: an open asks many before it reads.
#[tokio::test]
async fn each_size_asked_counts_as_getting_on() {
    let store = Arc::new(object_store::memory::InMemory::new());
    let blobs = ObjectBlobs::new(store);
    blobs
        .put("sizes/file", bytes::Bytes::from_static(b"four"))
        .await
        .unwrap();
    let account = Account::new();
    let size = account.of(blobs.size("sizes/file")).await.unwrap();
    assert_eq!(size, Some(4));
    assert_eq!(account.steps(), 1);
}
