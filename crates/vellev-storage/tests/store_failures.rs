//! What a node reads of the store's failures (VEL-89). The counts are the
//! process's, so this binary holds one test and reads them alone.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use vellev_storage::blobs::{Blobs, ObjectBlobs};
use vellev_storage::failures::{Failures, StoreFault, StoreOp};
use vellev_storage::StorageError;

/// How the store answers one request for a range.
#[derive(Clone, Copy, Debug)]
enum Answer {
    Whole,
    Short,
    Long,
    Refused,
}

/// A store that answers its next ranges as told, and then whole.
#[derive(Debug, Default)]
struct Answers {
    inner: InMemory,
    told: Mutex<VecDeque<Answer>>,
}

impl std::fmt::Display for Answers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "answers as told")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Answers {
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let told = self.told.lock().unwrap().pop_front();
        let told = told.unwrap_or(Answer::Whole);
        if let Answer::Refused = told {
            return Err(object_store::Error::Generic {
                store: "s3",
                source: "refused".into(),
            });
        }
        let found = self.inner.get_opts(location, options).await?;
        let (meta, range, attributes) = (
            found.meta.clone(),
            found.range.clone(),
            found.attributes.clone(),
        );
        let mut came = found.bytes().await?.to_vec();
        match told {
            Answer::Short => came.truncate(came.len() - 1),
            Answer::Long => came.push(0),
            Answer::Whole | Answer::Refused => {}
        }
        let came = futures::stream::once(async move { Ok(Bytes::from(came)) });
        Ok(GetResult {
            payload: GetResultPayload::Stream(came.boxed()),
            meta,
            range,
            attributes,
        })
    }
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }
    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// VEL-89: a range answered short or long is a request the store failed,
/// counted for each try that was, as a try it refuses is: the first too,
/// when the second brings the file.
#[tokio::test]
async fn a_range_answered_short_or_long_is_counted_as_a_store_failure() {
    use Answer::*;
    let store = Arc::new(Answers::default());
    let blobs = ObjectBlobs::new(store.clone());
    let file = Bytes::from_static(b"sixteen bytes...");
    blobs.put("file", file.clone()).await.unwrap();
    let failed = || Failures::process().store(StoreOp::Get, StoreFault::Other);

    let cases: [(&[Answer], bool, u64); 5] = [
        (&[Whole], true, 0),
        (&[Refused, Whole], true, 1),
        (&[Short, Whole], true, 1),
        (&[Short, Short], false, 2),
        // The second try asks from past what it may, which the store
        // refuses.
        (&[Long], false, 2),
    ];
    for (told, comes, counted) in cases {
        *store.told.lock().unwrap() = told.iter().copied().collect();
        let before = failed();
        let read = blobs.get("file").await;
        match comes {
            true => assert_eq!(read.unwrap(), file, "{told:?}"),
            false => assert!(
                matches!(read, Err(StorageError::Blob { .. })),
                "{told:?}: {read:?}"
            ),
        }
        assert_eq!(failed() - before, counted, "{told:?}");
    }
}
