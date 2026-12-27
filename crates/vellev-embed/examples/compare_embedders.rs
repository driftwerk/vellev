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
//!   alone. That is what a mixed fleet does;
//! - for texts over the 512 tokens the model reads, the cosine between the
//!   two vectors again, and between each side's vector of a text and of the
//!   same text with a paragraph appended. The second shows both stop reading
//!   within the text, which also shows the text is over the limit.
//!
//! Not compared: a longer text whose first 51,200 characters, short of any
//! word the cut splits, come to fewer than 512 tokens, as where much of them
//! makes no token, or is unbroken runs of over a hundred letters and digits,
//! which make one token each. TEI is given all of it and reads further than
//! local, which cuts it there (docs/releases.md). Only such a text can
//! differ for the cut.
//!
//! The limits are in `LIMITS` below. Those of the short texts were set
//! before a first run, from what the fixture's GPU re-embedding showed
//! (cosine 1.000000000 against the CPU's), and that of the long texts was
//! tightened after one: a limit is raised only by a finding that says why
//! the difference does not matter, never to pass.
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

use serde_json::{json, Value};
use vellev_core::HttpApi;
use vellev_embed::{Http, Local, Provider, Purpose, LONGEST_TEXT};

const MODEL: &str = "BAAI/bge-base-en-v1.5";
const DIMENSIONS: u32 = 768;
const QUERY_PREFIX: &str = "Represent this sentence for searching relevant passages: ";
const BATCH: usize = 64;
const TOP: usize = 10;
/// Words of prose that are well over 512 tokens: no word is less than one.
const OVER_WORDS: usize = 600;
/// Words of prose that are past [`LONGEST_TEXT`] characters, where local
/// cuts a text and TEI does not.
const CUT_WORDS: usize = 10_000;

/// What must hold, and the most it may be off by.
struct Limits {
    /// No text's two vectors may be less alike than this.
    least_cosine: f64,
    /// Of a query's ten nearest, the share a mixed fleet finds the same,
    /// on average.
    mean_overlap: f64,
    /// The least cosine of a long text, between the sides and between one
    /// side's vectors of it with and without a tail. Closer than for short
    /// texts, as a side that cuts one token short of the other can still be
    /// over 0.999 alike.
    long_cosine: f64,
}

const LIMITS: Limits = Limits {
    least_cosine: 0.999,
    mean_overlap: 0.99,
    long_cosine: 0.999_999,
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

/// An embedder, and what it is called when it fails.
#[derive(Clone, Copy)]
struct Side<'a> {
    name: &'static str,
    provider: &'a dyn Provider,
}

async fn embed(side: Side<'_>, kind: &str, texts: &[String], purpose: Purpose) -> Vec<Vec<f32>> {
    let mut all = Vec::with_capacity(texts.len());
    for batch in texts.chunks(BATCH) {
        all.extend(
            side.provider
                .embed(batch.to_vec(), purpose)
                .await
                .unwrap_or_else(|error| panic!("{}, {kind}: {error}", side.name)),
        );
    }
    for vector in &all {
        assert_eq!(vector.len(), DIMENSIONS as usize, "{}, {kind}", side.name);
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

/// The least of `cosines`, or NaN if any of them is.
fn least(cosines: &[f64]) -> f64 {
    cosines.iter().fold(f64::INFINITY, |least, &cosine| {
        if cosine < least || cosine.is_nan() {
            cosine
        } else {
            least
        }
    })
}

fn spread(cosines: &[f64]) -> (f64, f64, f64) {
    let mut sorted = cosines.to_vec();
    sorted.sort_by(f64::total_cmp);
    (
        least(cosines),
        quantile(&sorted, 0.01),
        quantile(&sorted, 0.5),
    )
}

/// Consecutive `texts` joined, each until it has `words` words.
fn gathered<'a>(
    mut texts: impl Iterator<Item = &'a String>,
    words: usize,
) -> impl Iterator<Item = String> {
    std::iter::from_fn(move || {
        let mut whole = String::new();
        while whole.split_whitespace().count() < words {
            whole.push_str(texts.next()?);
            whole.push(' ');
        }
        Some(whole)
    })
}

/// `length` characters of `alphabet` in no order a tokenizer knows, the same
/// for the same `seed`.
fn scrambled(seed: usize, length: usize, alphabet: &[u8]) -> String {
    (0..length)
        .map(|at| {
            let mixed = ((seed * 1_000 + at + 1) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32;
            char::from(alphabet[mixed as usize % alphabet.len()])
        })
        .collect()
}

/// A line of long words: hex, base64 and a URL, which are many tokens each,
/// and a run of over a hundred characters, which is one.
fn unbroken(seed: usize) -> String {
    const HEX: &[u8] = b"0123456789abcdef";
    const BASE64: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    // Without BASE64's punctuation, at which a tokenizer splits a word.
    let (letters_and_digits, _) = BASE64.split_at(62);
    format!(
        "{} {}= https://example.com/{}/{}?token={} {}\n",
        scrambled(seed * 5, 64, HEX),
        scrambled(seed * 5 + 1, 87, BASE64),
        scrambled(seed * 5 + 2, 16, HEX),
        scrambled(seed * 5 + 3, 24, BASE64),
        scrambled(seed * 5 + 4, 32, HEX),
        scrambled(seed * 5, 160, letters_and_digits),
    )
}

/// A language to a text: accented Latin, which is in the model's vocabulary
/// once its accents are stripped, and Chinese with emoji, much of which is
/// unknown to it.
const LANGUAGES: [&str; 9] = [
    "Le garçon a mangé une crêpe à côté de la fenêtre.",
    "Die Bäume blühen früh, während die Vögel südwärts fliegen.",
    "El niño pidió un café después de la reunión en Málaga.",
    "A informação não está disponível até amanhã de manhã.",
    "Žluťoučký kůň úpěl ďábelské ódy při západu slunce.",
    "Sjöfåglar häckar på öarna när våren äntligen återvänder.",
    "Zażółć gęślą jaźń, powiedział stary rybak nad rzeką.",
    "Az árvíztűrő tükörfúrógép a műhely sarkában pihen.",
    "向量数据库按相似度检索记忆。🙂🚀",
];

/// Texts over 512 tokens of one kind.
struct Long {
    kind: &'static str,
    purpose: Purpose,
    texts: Vec<String>,
}

fn long(documents: &[String]) -> Vec<Long> {
    let prose: Vec<String> = gathered(documents.iter(), OVER_WORDS).take(32).collect();
    // From the other end, so that none begins as a text of prose does.
    let past_the_cut: Vec<String> = gathered(documents.iter().rev(), CUT_WORDS)
        .take(4)
        .collect();
    assert!(
        prose.len() == 32
            && past_the_cut.len() == 4
            && past_the_cut
                .iter()
                .all(|text| text.chars().count() > LONGEST_TEXT),
        "too few documents to make the long texts of"
    );
    let mut words = documents.iter().flat_map(|text| text.split_whitespace());
    let json: Vec<String> = (0..8)
        .map(|_| {
            words
                .by_ref()
                .take(60)
                .enumerate()
                .map(|(n, word)| json!({"id": n, "word": word, "score": n * 7}).to_string())
                .collect()
        })
        .collect();
    let set = |kind, purpose, texts| Long {
        kind,
        purpose,
        texts,
    };
    vec![
        set(
            "long queries",
            Purpose::Query,
            prose
                .iter()
                .take(8)
                .map(|text| format!("{QUERY_PREFIX}{text}"))
                .collect(),
        ),
        set("prose", Purpose::Document, prose),
        set("past the local cut", Purpose::Document, past_the_cut),
        set("JSON", Purpose::Document, json),
        set(
            "accented Latin, Chinese and emoji",
            Purpose::Document,
            LANGUAGES
                .iter()
                .map(|sentence| (0..60).map(|n| format!("{n}. {sentence} ")).collect())
                .collect(),
        ),
        set(
            "long unbroken words",
            Purpose::Document,
            (0..8)
                .map(|text| (0..40).map(|line| unbroken(text * 100 + line)).collect())
                .collect(),
        ),
    ]
}

fn cosines(a: &[Vec<f32>], b: &[Vec<f32>]) -> Vec<f64> {
    a.iter().zip(b).map(|(a, b)| cosine(a, b)).collect()
}

/// The long texts' rows of the report, and whether every one holds.
async fn compare_long(
    local: Side<'_>,
    tei: Side<'_>,
    long: Vec<Long>,
    documents: &[String],
) -> (String, bool) {
    let mut report = String::from(
        "| over 512 tokens | texts | least cosine, local vs TEI | local, tail appended | TEI, tail appended |\n|---|---|---|---|---|\n",
    );
    let mut held = true;
    for Long {
        kind,
        purpose,
        texts,
    } in long
    {
        let tailed: Vec<String> = texts
            .iter()
            .zip(documents.iter().rev())
            .map(|(text, tail)| format!("{text} {tail}"))
            .collect();
        let local_whole = embed(local, kind, &texts, purpose).await;
        let tei_whole = embed(tei, kind, &texts, purpose).await;
        // Where local cuts both texts to the same characters, its two
        // inputs are one, and comparing them would show nothing.
        let cut_first = texts.iter().all(|text| text.chars().count() > LONGEST_TEXT);
        let local_tail = match cut_first {
            true => None,
            false => Some(cosines(
                &local_whole,
                &embed(local, kind, &tailed, purpose).await,
            )),
        };
        let columns = [
            Some(cosines(&local_whole, &tei_whole)),
            local_tail,
            Some(cosines(
                &tei_whole,
                &embed(tei, kind, &tailed, purpose).await,
            )),
        ];
        // A NaN is not at least any limit.
        held &= columns
            .iter()
            .flatten()
            .flatten()
            .all(|&cosine| cosine >= LIMITS.long_cosine);
        let [across, local_tail, tei_tail] = columns.map(|cosines| {
            cosines.map_or_else(
                || "n/a, cut first".to_string(),
                |cosines| format!("{:.9}", least(&cosines)),
            )
        });
        writeln!(
            report,
            "| {kind} | {} | {across} | {local_tail} | {tei_tail} |",
            texts.len()
        )
        .unwrap();
    }
    (report, held)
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
    // Made first: too few documents for them ends the run before it embeds.
    let long = long(&documents);
    let local = Local::new(MODEL, DIMENSIONS, &cache).expect("the local model");
    let tei = Http::new(&url, HttpApi::Tei, MODEL, None).expect("the TEI endpoint");

    let local_side = Side {
        name: "local",
        provider: &local,
    };
    let tei_side = Side {
        name: "TEI",
        provider: &tei,
    };
    let local_docs = embed(local_side, "documents", &documents, Purpose::Document).await;
    let tei_docs = embed(tei_side, "documents", &documents, Purpose::Document).await;
    let local_queries = embed(local_side, "queries", &questions, Purpose::Query).await;
    let tei_queries = embed(tei_side, "queries", &questions, Purpose::Query).await;
    let (long_rows, long_held) = compare_long(local_side, tei_side, long, &documents).await;
    local.close().await;

    let doc_cosines = cosines(&local_docs, &tei_docs);
    let query_cosines = cosines(&local_queries, &tei_queries);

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
    let held = long_held && finite && least >= LIMITS.least_cosine && mixed >= LIMITS.mean_overlap;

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
    writeln!(report, "{long_rows}").unwrap();
    writeln!(
        report,
        "Limits: least cosine at least {}, a mixed fleet's mean overlap at least {}, \
         a long text's cosines at least {}.\n",
        LIMITS.least_cosine, LIMITS.mean_overlap, LIMITS.long_cosine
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
