//! Does vellev's local bge-base give the vectors a text-embeddings-inference
//! server gives? A fleet may hold both: memories are stored by one and
//! searched by the other, and a stored vector is compared with a query's
//! directly, so whatever differs between them is recall lost.
//!
//! Embeds the same texts with `Local` and with `Http` (TEI) and reports:
//! - the cosine between the two vectors of each text, documents and queries
//!   (queries with the model's query prefix, as vellev sends them);
//! - for each query, how many of its ten nearest documents (exact, by
//!   cosine) are the same when the stored vectors are TEI's and the query
//!   is local's, and the other way about, against the nearest by local's
//!   alone. That is what a mixed fleet does.
//!
//! The limits are in `LIMITS` below. They were set before a first run, from
//! what the fixture's GPU re-embedding showed (cosine 1.000000000 against
//! the CPU's): a limit is raised only by a finding that says why the
//! difference does not matter, never to pass.
//!
//! ```sh
//! cargo run --release -p vellev-embed --example compare_embedders -- \
//!   DOCS.jsonl QUERIES.jsonl TEI_URL OUT.md [DOCUMENTS] [QUERIES] [STRIDE] [CACHE]
//! ```
//!
//! `DOCS.jsonl` lines hold `content`, `QUERIES.jsonl` lines `text`
//! (scripts/recall-fixture/prepare.py makes both; the recall fixture's own
//! `memories.jsonl` and `queries.vectors.jsonl` read the same). Documents
//! are every `STRIDE`th line, so a sample is of many articles. Exits 1
//! when a limit is not held.

use std::fmt::Write as _;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use serde_json::Value;
use vellev_core::HttpApi;
use vellev_embed::{Http, Local, Provider, Purpose};

const MODEL: &str = "BAAI/bge-base-en-v1.5";
const DIMENSIONS: u32 = 768;
const QUERY_PREFIX: &str = "Represent this sentence for searching relevant passages: ";
const BATCH: usize = 64;
const TOP: usize = 10;

/// What must hold, and the most it may be off by.
struct Limits {
    /// No text's two vectors may be less alike than this.
    least_cosine: f64,
    /// Of a query's ten nearest, the share a mixed fleet finds the same,
    /// on average.
    mean_overlap: f64,
}

const LIMITS: Limits = Limits {
    least_cosine: 0.999,
    mean_overlap: 0.99,
};

fn lines(path: &Path, field: &str, most: usize, stride: usize) -> Vec<String> {
    let file = std::fs::File::open(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    BufReader::new(file)
        .lines()
        .step_by(stride)
        .take(most)
        .map(|line| {
            let row: Value = serde_json::from_str(&line.unwrap()).unwrap();
            row[field].as_str().expect("a text").to_string()
        })
        .collect()
}

async fn embed(provider: &dyn Provider, texts: &[String], purpose: Purpose) -> Vec<Vec<f32>> {
    let mut all = Vec::with_capacity(texts.len());
    for batch in texts.chunks(BATCH) {
        all.extend(provider.embed(batch.to_vec(), purpose).await.unwrap());
    }
    for vector in &all {
        assert_eq!(vector.len(), DIMENSIONS as usize);
    }
    all
}

fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let (mut dot, mut na, mut nb) = (0f64, 0f64, 0f64);
    for (x, y) in a.iter().zip(b) {
        let (x, y) = (f64::from(*x), f64::from(*y));
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    dot / (na.sqrt() * nb.sqrt())
}

/// The ids of the `TOP` documents nearest `query`, exact, by cosine, ties by
/// id.
fn nearest(query: &[f32], documents: &[Vec<f32>]) -> Vec<usize> {
    let mut scored: Vec<(f64, usize)> = documents
        .iter()
        .enumerate()
        .map(|(id, document)| (cosine(query, document), id))
        .collect();
    scored.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    scored.iter().take(TOP).map(|(_, id)| *id).collect()
}

fn overlap(a: &[usize], b: &[usize]) -> f64 {
    a.iter().filter(|id| b.contains(id)).count() as f64 / TOP as f64
}

fn quantile(sorted: &[f64], q: f64) -> f64 {
    sorted[((sorted.len() - 1) as f64 * q).round() as usize]
}

fn spread(cosines: &[f64]) -> (f64, f64, f64) {
    let mut sorted = cosines.to_vec();
    sorted.sort_by(f64::total_cmp);
    (sorted[0], quantile(&sorted, 0.01), quantile(&sorted, 0.5))
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let docs = PathBuf::from(args.next().expect("DOCS.jsonl"));
    let queries = PathBuf::from(args.next().expect("QUERIES.jsonl"));
    let url = args.next().expect("TEI_URL");
    let out = PathBuf::from(args.next().expect("OUT.md"));
    let n_docs: usize = args.next().map_or(2000, |n| n.parse().unwrap());
    let n_queries: usize = args.next().map_or(200, |n| n.parse().unwrap());
    let stride: usize = args.next().map_or(1, |n| n.parse().unwrap());
    let cache = PathBuf::from(args.next().unwrap_or_else(|| "models".into()));
    assert!(n_docs > TOP && n_queries > 0, "too few texts to compare");

    let documents = lines(&docs, "content", n_docs, stride);
    let questions: Vec<String> = lines(&queries, "text", n_queries, 1)
        .into_iter()
        .map(|q| format!("{QUERY_PREFIX}{q}"))
        .collect();

    assert!(
        documents.len() > TOP && !questions.is_empty(),
        "read {} documents and {} queries: too few to compare",
        documents.len(),
        questions.len()
    );
    let local = Local::new(MODEL, DIMENSIONS, &cache).expect("the local model");
    let tei = Http::new(&url, HttpApi::Tei, MODEL, None).expect("the TEI endpoint");

    let local_docs = embed(&local, &documents, Purpose::Document).await;
    let tei_docs = embed(&tei, &documents, Purpose::Document).await;
    let local_queries = embed(&local, &questions, Purpose::Query).await;
    let tei_queries = embed(&tei, &questions, Purpose::Query).await;
    local.close().await;

    let doc_cosines: Vec<f64> = local_docs
        .iter()
        .zip(&tei_docs)
        .map(|(a, b)| cosine(a, b))
        .collect();
    let query_cosines: Vec<f64> = local_queries
        .iter()
        .zip(&tei_queries)
        .map(|(a, b)| cosine(a, b))
        .collect();

    // Neighbours, by local's own vectors alone, are what the others are
    // held to.
    let (mut tei_alone, mut tei_query_local_docs, mut local_query_tei_docs) = (0.0, 0.0, 0.0);
    for n in 0..local_queries.len() {
        let base = nearest(&local_queries[n], &local_docs);
        tei_alone += overlap(&base, &nearest(&tei_queries[n], &tei_docs));
        tei_query_local_docs += overlap(&base, &nearest(&tei_queries[n], &local_docs));
        local_query_tei_docs += overlap(&base, &nearest(&local_queries[n], &tei_docs));
    }
    let count = local_queries.len() as f64;
    let (tei_alone, tei_query_local_docs, local_query_tei_docs) = (
        tei_alone / count,
        tei_query_local_docs / count,
        local_query_tei_docs / count,
    );

    let (doc_min, doc_p1, doc_median) = spread(&doc_cosines);
    let (query_min, query_p1, query_median) = spread(&query_cosines);
    let least = doc_min.min(query_min);
    let mixed = tei_query_local_docs.min(local_query_tei_docs);
    // A NaN (a zero vector from one side) is not a cosine that holds.
    let finite = doc_cosines
        .iter()
        .chain(&query_cosines)
        .all(|c| c.is_finite());
    let held = finite && least >= LIMITS.least_cosine && mixed >= LIMITS.mean_overlap;

    let mut report = String::new();
    writeln!(report, "## Local bge-base against TEI\n").unwrap();
    writeln!(
        report,
        "{} documents and {} queries, {MODEL}, {DIMENSIONS} dimensions.\n",
        documents.len(),
        questions.len()
    )
    .unwrap();
    writeln!(
        report,
        "| cosine, local vs TEI | least | 1st percentile | median |\n|---|---|---|---|"
    )
    .unwrap();
    writeln!(
        report,
        "| documents | {doc_min:.9} | {doc_p1:.9} | {doc_median:.9} |"
    )
    .unwrap();
    writeln!(
        report,
        "| queries | {query_min:.9} | {query_p1:.9} | {query_median:.9} |\n"
    )
    .unwrap();
    writeln!(
        report,
        "| share of the ten nearest kept, against local alone | mean |\n|---|---|"
    )
    .unwrap();
    writeln!(report, "| TEI queries on TEI documents | {tei_alone:.4} |").unwrap();
    writeln!(
        report,
        "| TEI queries on local documents | {tei_query_local_docs:.4} |"
    )
    .unwrap();
    writeln!(
        report,
        "| local queries on TEI documents | {local_query_tei_docs:.4} |\n"
    )
    .unwrap();
    writeln!(
        report,
        "Limits: least cosine at least {}, a mixed fleet's mean overlap at least {}.\n",
        LIMITS.least_cosine, LIMITS.mean_overlap
    )
    .unwrap();
    match held {
        true => writeln!(report, "**Held.**").unwrap(),
        false => writeln!(report, "**Not held.** The two embedders do not give one model's vectors; memories must not mix them.").unwrap(),
    }
    std::fs::write(&out, &report).unwrap();
    print!("{report}");
    if !held {
        std::process::exit(1);
    }
}
