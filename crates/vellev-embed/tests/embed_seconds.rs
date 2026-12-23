//! How long the node waits on an embedding model, by who runs the model and
//! by what it is wanted for (a search's query, or documents to store),
//! timed where the model is called: so a text answered from a vector kept,
//! one that waits for another's, and one that is blank are never timed, as
//! none of them asks the model anything. DW-642.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use vellev_core::{Embedding, EmbeddingProvider, HttpApi};
use vellev_embed::{
    EmbedError, EmbedPath, EmbedTimings, Embedder, Provider, ProviderKind, Purpose, Result,
};

#[derive(Debug, Default)]
struct Slow {
    calls: AtomicUsize,
    failing: AtomicUsize,
}

#[async_trait]
impl Provider for Slow {
    async fn embed(&self, texts: Vec<String>, _: Purpose) -> Result<Vec<Vec<f32>>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        if self.failing.load(Ordering::SeqCst) > 0 {
            self.failing.fetch_sub(1, Ordering::SeqCst);
            return Err(EmbedError::Failed {
                model: "slow".into(),
                reason: "not now".into(),
            });
        }
        Ok(texts.iter().map(|_| vec![1.0, 0.0]).collect())
    }
}

fn embedding(provider: EmbeddingProvider) -> Embedding {
    Embedding {
        provider,
        model: "slow".into(),
        dimensions: 2,
        query_prefix: None,
        document_prefix: None,
        properties: Vec::new(),
    }
}

fn http() -> EmbeddingProvider {
    EmbeddingProvider::Http {
        url: "http://stand-in".into(),
        api: HttpApi::default(),
    }
}

fn counts(timings: &EmbedTimings) -> Vec<(&'static str, &'static str, u64)> {
    let mut seen = Vec::new();
    for provider in ProviderKind::ALL {
        for path in EmbedPath::ALL {
            let count = timings.seconds(provider, path).count;
            if count > 0 {
                seen.push((provider.name(), path.name(), count));
            }
        }
    }
    seen
}

#[tokio::test]
async fn a_call_to_the_model_is_timed_by_who_runs_it_and_what_it_is_for() {
    let timings = Arc::new(EmbedTimings::default());
    assert!(counts(&timings).is_empty());
    let local = Embedder::new(
        Arc::new(Slow::default()),
        embedding(EmbeddingProvider::Local),
    )
    .timed_by(timings.clone());
    let remote =
        Embedder::new(Arc::new(Slow::default()), embedding(http())).timed_by(timings.clone());

    local
        .documents(&["a fox".into(), "a hen".into()])
        .await
        .unwrap();
    assert_eq!(
        counts(&timings),
        [("local", "write", 1)],
        "one call for both texts"
    );
    remote.query("fox").await.unwrap();
    assert_eq!(
        counts(&timings),
        [("local", "write", 1), ("http", "search", 1)]
    );
    let seconds = timings.seconds(ProviderKind::Http, EmbedPath::Search);
    assert!(seconds.sum >= 0.015, "it waited 20 ms: {seconds:?}");
}

#[tokio::test]
async fn a_text_that_asks_the_model_nothing_is_not_timed() {
    let timings = Arc::new(EmbedTimings::default());
    let slow = Arc::new(Slow::default());
    let embedder = Embedder::new(slow.clone(), embedding(http())).timed_by(timings.clone());

    // Blank: never sent.
    embedder.query("  ").await.unwrap();
    embedder.documents(&["".into()]).await.unwrap();
    assert!(counts(&timings).is_empty());

    // The same query at once: one asks, the other waits for it.
    let (first, second) = tokio::join!(embedder.query("fox"), embedder.query("fox"));
    first.unwrap();
    second.unwrap();
    assert_eq!(slow.calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&timings), [("http", "search", 1)]);

    // And again later: answered from what is kept.
    embedder.query("fox").await.unwrap();
    assert_eq!(counts(&timings), [("http", "search", 1)]);
}

/// A call the model fails is as slow as the model was, and is timed.
#[tokio::test]
async fn a_failed_call_is_timed() {
    let timings = Arc::new(EmbedTimings::default());
    let slow = Arc::new(Slow::default());
    slow.failing.store(1, Ordering::SeqCst);
    let embedder = Embedder::new(slow.clone(), embedding(http())).timed_by(timings.clone());
    assert!(embedder.documents(&["a fox".into()]).await.is_err());
    assert_eq!(counts(&timings), [("http", "write", 1)]);
}
