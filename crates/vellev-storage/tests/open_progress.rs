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
