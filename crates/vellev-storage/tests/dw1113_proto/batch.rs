//! PROTOTYPE (DW-1113). Bulk delete from the test's side, with no product
//! change: the `delete` calls of one tenant made in one turn go to the store
//! as one `DeleteObjects` request. `backups::delete` starts the deletes of a
//! batch together, so the requests are its batches. A lone call stays a
//! single `DELETE`. Every other call goes to `ObjectBlobs` as it is.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::aws::AmazonS3;
use object_store::path::Path;
use object_store::ObjectStore;
use tokio::sync::oneshot;
use vellev_storage::blobs::{Blobs, Created, Listed, Local, ObjectBlobs, Spill};
use vellev_storage::{Result, StorageError};

tokio::task_local! {
    /// The tenant of the bulk delete being sent: its URL names no key.
    pub static BULK: String;
}

/// A bug planted on purpose, to see a rule fail.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Plant {
    None,
    /// Each delete goes on its own.
    Singles,
    /// A key the store refuses is taken for deleted.
    IgnoreErrors,
}

/// The tenant a key is of: under `_backups/`, the part after it.
pub fn tenant(key: &str) -> String {
    let mut parts = key.split('/');
    let first = parts.next().unwrap_or_default();
    match first {
        "_backups" => parts.next().unwrap_or_default().to_string(),
        other => other.to_string(),
    }
}

type Told = oneshot::Sender<std::result::Result<(), String>>;

type Pending = Mutex<HashMap<String, Vec<(String, Told)>>>;

/// A tenant's sender not yet sending: given up, it takes the calls with it,
/// which then fail and do not wait.
struct Lead<'a>(&'a Pending, &'a str);

impl Drop for Lead<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(self.1);
    }
}

#[derive(Debug)]
pub struct Gathered {
    inner: ObjectBlobs,
    store: Arc<AmazonS3>,
    plant: Plant,
    /// Each tenant's calls not yet sent; the first of them sends.
    pending: Pending,
}

impl Gathered {
    pub fn new(store: Arc<AmazonS3>, plant: Plant) -> Self {
        Self {
            inner: ObjectBlobs::new(store.clone()),
            store,
            plant,
            pending: Mutex::default(),
        }
    }

    /// One request for all of `keys`, and what it says of them together.
    async fn bulk(&self, tenant: String, keys: &[String]) -> std::result::Result<(), String> {
        let paths: Vec<_> = keys.iter().map(|k| Ok(Path::from(k.as_str()))).collect();
        let sent = async {
            let mut replies = self.store.delete_stream(stream::iter(paths).boxed());
            let mut refused = Vec::new();
            while let Some(reply) = replies.next().await {
                if let Err(error) = reply {
                    refused.push(error.to_string());
                }
            }
            refused
        };
        let refused = BULK.scope(tenant, sent).await;
        match refused.first() {
            Some(first) if self.plant != Plant::IgnoreErrors => {
                Err(format!("{} not deleted: {first}", refused.len()))
            }
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl Blobs for Gathered {
    async fn delete(&self, key: &str) -> Result<()> {
        if self.plant == Plant::Singles {
            return self.inner.delete(key).await;
        }
        let of = tenant(key);
        let (told, answer) = oneshot::channel();
        let first = {
            let mut pending = self.pending.lock().unwrap();
            let calls = pending.entry(of.clone()).or_default();
            calls.push((key.to_string(), told));
            calls.len() == 1
        };
        if first {
            // The rest of the batch is polled before this comes back.
            let lead = Lead(&self.pending, &of);
            tokio::task::yield_now().await;
            let calls = self.pending.lock().unwrap().remove(&of);
            std::mem::forget(lead);
            let (keys, told): (Vec<String>, Vec<Told>) =
                calls.unwrap_or_default().into_iter().unzip();
            let done = match keys.as_slice() {
                [one] => self.inner.delete(one).await.map_err(|e| e.to_string()),
                _ => self.bulk(of, &keys).await,
            };
            for told in told {
                drop(told.send(done.clone()));
            }
        }
        let done = answer.await.unwrap_or_else(|_| Err("not sent".to_string()));
        done.map_err(|said| StorageError::Blob {
            key: key.to_string(),
            source: said.into(),
        })
    }

    async fn put(&self, key: &str, bytes: Bytes) -> Result<()> {
        self.inner.put(key, bytes).await
    }
    async fn put_spilled(&self, key: &str, bytes: Bytes, spill: Arc<Spill>) -> Result<()> {
        self.inner.put_spilled(key, bytes, spill).await
    }
    async fn put_new(&self, key: &str, bytes: Bytes) -> Result<Created> {
        self.inner.put_new(key, bytes).await
    }
    fn creates_at_most(&self) -> Option<usize> {
        self.inner.creates_at_most()
    }
    fn lists_from_in_key_order(&self) -> bool {
        self.inner.lists_from_in_key_order()
    }
    fn lands_within(&self) -> Duration {
        self.inner.lands_within()
    }
    fn spilled_up_in_parts_of(&self) -> Option<usize> {
        self.inner.spilled_up_in_parts_of()
    }
    async fn put_parts(&self, key: &str, parts: BoxStream<'_, Result<Bytes>>) -> Result<()> {
        self.inner.put_parts(key, parts).await
    }
    async fn size(&self, key: &str) -> Result<Option<u64>> {
        self.inner.size(key).await
    }
    async fn get(&self, key: &str) -> Result<Bytes> {
        self.inner.get(key).await
    }
    fn parts<'a>(&'a self, key: &'a str) -> BoxStream<'a, Result<Bytes>> {
        self.inner.parts(key)
    }
    async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
        self.inner.list(prefix).await
    }
    async fn list_from(&self, prefix: &str, after: &str, limit: usize) -> Result<Vec<Listed>> {
        self.inner.list_from(prefix, after, limit).await
    }
    async fn list_within(&self, prefix: &str, each: Duration) -> Result<Vec<Listed>> {
        self.inner.list_within(prefix, each).await
    }
    fn keeps_local(&self) -> bool {
        self.inner.keeps_local()
    }
    async fn local(&self, key: &str) -> Result<Option<Local>> {
        self.inner.local(key).await
    }
}
