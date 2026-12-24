//! The shapes of row the memory rules measure.

use super::*;
use serde_json::{Map, Value as JsonValue};

/// The most properties a row here holds besides those of `schema`.
pub const WIDEST_SCHEMA: usize = 30;

/// The name of the `of`th collection written to.
pub fn docs(of: usize) -> CollectionName {
    name(&format!("docs{of}"))
}

pub fn collection(of: usize, dimensions: usize) -> Mutation {
    let mut schema = schema(&format!("docs{of}"));
    schema.embedding.dimensions = dimensions as u32;
    schema.properties.push(Property {
        filterable: false,
        ..Property::new("body", DataType::Text)
    });
    schema.properties.push(Property {
        filterable: false,
        ..Property::new("notes", DataType::Text).searchable()
    });
    for property in 0..WIDEST_SCHEMA {
        let name = format!("p{property}");
        schema.properties.push(Property::new(&name, DataType::Int));
    }
    Mutation::CreateCollection(Box::new(schema))
}

/// The text each row's title holds.
#[derive(Debug, Clone, Copy)]
pub enum Text {
    /// "row" and its number.
    Short,
    /// 200 words, each found in this row alone: as code, paths and ids are.
    Unique,
    /// 200 words drawn from 50,000, the commoner far more often.
    Wide,
    /// 200 words drawn from 20.
    Few,
    /// 200 words drawn evenly from 50,000, each of a row's nearly always
    /// different: as many tokens as text of its length can hold.
    Even,
    /// 100 words of 40 characters, each found in this row alone.
    LongUnique,
    /// About 120 words in about 690 bytes, about 60 of them different and
    /// no stopwords, the rest of them stopwords: as the bench's passages
    /// are.
    Passage,
    /// The rows from `from` up to `to` of the run, however its segments
    /// fall, hold `words` words drawn evenly from 50,000, as a bulk import of
    /// long documents does, or if `short`, of four letters drawn from 65,536,
    /// whose tokens outweigh their text the more, and if `unfiltered`, in a
    /// property searched on and not filtered on, so that tokens are most of
    /// all such a row comes to; of the rest, one in two holds "row" and its
    /// number and the other no text at all.
    Block {
        from: usize,
        to: usize,
        words: usize,
        short: bool,
        unfiltered: bool,
    },
    /// "row" and its number, and a body of 800 words, each found in this row
    /// alone, in a property neither searched nor filtered on.
    Bodied,
    /// "row" and its number, and this many properties of a number found in
    /// this row alone, each filtered on.
    Properties(usize),
    /// "row" and its number, and a text array of this many tags, each found
    /// in this row alone and filtered on.
    Tags(usize),
}

impl Text {
    /// Row `n`'s title.
    pub fn of(self, n: usize, random: &mut Random) -> String {
        let words = |word: &mut dyn FnMut(usize) -> String| {
            (0..200).map(word).collect::<Vec<_>>().join(" ")
        };
        match self {
            Self::Short | Self::Bodied | Self::Properties(_) | Self::Tags(_) => {
                format!("row {n}")
            }
            Self::Unique => words(&mut |at| format!("u{n}x{at}")),
            Self::Wide => words(&mut |_| format!("w{}", Self::ranked(random))),
            Self::Few => words(&mut |_| format!("f{}", (Self::drawn(random) * 20.0) as usize)),
            Self::Even => words(&mut |_| format!("e{}", (Self::drawn(random) * 50_000.0) as usize)),
            Self::LongUnique => (0..100)
                .map(|at| format!("{:x>40}", format!("l{n}y{at}")))
                .collect::<Vec<_>>()
                .join(" "),
            Self::Passage => {
                const STOPWORDS: [&str; 8] = ["the", "of", "and", "in", "to", "a", "that", "it"];
                (0..120)
                    .map(|at| match at % 3 {
                        0 => STOPWORDS[(Self::drawn(random) * 8.0) as usize].to_string(),
                        _ => format!("pas{}", Self::ranked(random)),
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
            }
            Self::Block {
                from,
                to,
                words,
                short,
                ..
            } if (from..to).contains(&n) => (0..words)
                .map(|_| match short {
                    true => format!("{:04x}", (Self::drawn(random) * 65_536.0) as usize),
                    false => format!("e{}", (Self::drawn(random) * 50_000.0) as usize),
                })
                .collect::<Vec<_>>()
                .join(" "),
            Self::Block { .. } if n.is_multiple_of(2) => String::new(),
            Self::Block { .. } => format!("row {n}"),
        }
    }

    /// The properties of the row at `place` of the run, numbered `n`.
    pub fn properties(self, place: usize, n: usize, random: &mut Random) -> Map<String, JsonValue> {
        let mut properties = json!({ "n": n }).as_object().unwrap().clone();
        let title = self.of(place, random);
        let in_notes = matches!(self, Self::Block { from, to, unfiltered: true, .. }
            if (from..to).contains(&place));
        if !title.is_empty() {
            let name = if in_notes { "notes" } else { "title" };
            properties.insert(name.to_string(), json!(title));
        }
        match self {
            Self::Bodied => {
                let words: Vec<String> = (0..800).map(|at| format!("b{n}x{at}")).collect();
                properties.insert("body".to_string(), json!(words.join(" ")));
            }
            Self::Properties(many) => {
                for property in 0..many {
                    properties.insert(format!("p{property}"), json!(n * WIDEST_SCHEMA + property));
                }
            }
            Self::Tags(many) => {
                let tags: Vec<String> = (0..many).map(|at| format!("t{n}x{at}")).collect();
                properties.insert("tags".to_string(), json!(tags));
            }
            _ => {}
        }
        properties
    }

    /// A draw from 0 up to 1.
    pub fn drawn(random: &mut Random) -> f32 {
        random.unit() + 0.5
    }

    /// A rank of 50,000: that to the power of a uniform draw, each rank
    /// about as often as its inverse, as words are.
    pub fn ranked(random: &mut Random) -> usize {
        50_000f32.powf(Self::drawn(random)) as usize
    }
}

/// Rows to commit.
#[derive(Debug, Clone, Copy)]
pub struct Writes {
    /// How many rows, of how many dimensions.
    pub rows: usize,
    pub dimensions: usize,
    /// The first row's number, which its id is made from.
    pub first: usize,
    /// The first row's place among all the rows the run holds.
    pub place: usize,
    pub text: Text,
    /// If given, every fourth row rewrites the one this many rows before
    /// it, which dies.
    pub rewriting: Option<usize>,
    /// How many collections the rows go to, each taking every so many rows.
    pub collections: usize,
}

impl Writes {
    /// The id of the row numbered `n`.
    pub fn id(&self, n: usize) -> ObjectId {
        let n = match self.rewriting {
            Some(back) if n % 4 == 3 && n >= back => n - back,
            _ => n,
        };
        ObjectId(uuid::Uuid::from_u128(n as u128))
    }
}

/// Commit `writes`.
pub async fn committed(writer: &Writer, random: &mut Random, writes: Writes) {
    for batch in (0..writes.rows).step_by(500) {
        let commit = (batch..(batch + 500).min(writes.rows))
            .map(|at| {
                let n = writes.first + at;
                Mutation::Upsert {
                    collection: docs(n % writes.collections),
                    id: writes.id(n),
                    properties: writes.text.properties(writes.place + at, n, random),
                    vector: Some(random.vector(writes.dimensions)),
                    only_if_version: None,
                }
            })
            .collect();
        writer.commit(commit).await.unwrap();
    }
}

/// Rows shaped as Driftwerk's own collections are, generated to match.
#[derive(Debug, Clone, Copy)]
pub enum Like {
    Memories,
    Artifacts,
    CodeEntities,
    CodeSummaries,
}

fn uuid_of(random: &mut Random) -> String {
    let mut part = || (f64::from(Text::drawn(random)) * 4_294_967_296.0) as u64;
    let (a, b, c, d) = (part(), part(), part(), part());
    let (b, c) = (b >> 16, c >> 16);
    format!(
        "{a:08x}-{b:04x}-4{:03x}-{c:04x}-{d:08x}{:04x}",
        b & 0xfff,
        c & 0xffff
    )
}

fn few(random: &mut Random, of: usize) -> usize {
    (Text::drawn(random) * of as f32) as usize
}

fn prose(random: &mut Random, low: usize, high: usize) -> String {
    let words = low + few(random, high - low);
    (0..words)
        .map(|at| match at % 3 {
            0 => "the".to_string(),
            _ => format!("wrd{}", Text::ranked(random)),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn date(random: &mut Random) -> String {
    let s = (f64::from(Text::drawn(random)) * 2_000_000.0) as u64;
    let (month, day, hour) = (1 + s % 12, 1 + s % 28, s % 24);
    let (minute, second, micros) = (s % 60, (s / 60) % 60, s % 999_983);
    format!("2026-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{micros:06}Z")
}

fn file_path(random: &mut Random) -> String {
    let (of, dir, file) = (few(random, 30), few(random, 20), few(random, 100));
    format!("crates/name{of}/src/dir{dir}/file{file}.rs")
}

impl Like {
    /// The `of`th collection, holding such rows.
    pub fn collection(self, of: usize, dimensions: usize) -> Mutation {
        use DataType::{Bool, Date, Int, Number, Text as T, TextArray};
        let searched = |name: &str| Property {
            filterable: false,
            ..Property::new(name, T).searchable()
        };
        let kept = |name: &str, data_type| Property {
            filterable: false,
            ..Property::new(name, data_type)
        };
        let filtered = |all: &[(&str, DataType)]| -> Vec<Property> {
            all.iter()
                .map(|(name, data_type)| Property::new(name, *data_type))
                .collect()
        };
        let mut schema = schema(&format!("docs{of}"));
        schema.embedding.dimensions = dimensions as u32;
        schema.properties = match self {
            Self::Memories => {
                let mut all = vec![searched("content")];
                all.extend(filtered(&[
                    ("memoryId", T),
                    ("layer", T),
                    ("owner", T),
                    ("visibility", T),
                    ("importance", Number),
                    ("tags", TextArray),
                    ("deleted", Bool),
                    ("accessCount", Int),
                    ("createdAt", Date),
                    ("lastAccessed", Date),
                    ("source", T),
                    ("identityId", T),
                    ("sourceSessionId", T),
                    ("sourceMessageIds", TextArray),
                    ("recurrenceCount", Int),
                    ("lastRecurrenceAt", Date),
                    ("eventTime", Date),
                ]));
                all
            }
            Self::Artifacts => {
                let mut all = vec![searched("text")];
                all.extend(filtered(&[("artifactId", T), ("textHash", T)]));
                all
            }
            Self::CodeEntities => {
                let mut all = filtered(&[
                    ("entityKey", T),
                    ("repoId", T),
                    ("kind", T),
                    ("filePath", T),
                    ("fill", T),
                    ("hash", T),
                ]);
                all.extend([
                    kept("qualifiedName", T),
                    kept("startLine", Int),
                    kept("endLine", Int),
                ]);
                all
            }
            Self::CodeSummaries => {
                let mut all = vec![searched("summaryText")];
                all.extend(filtered(&[
                    ("entityId", T),
                    ("repoId", T),
                    ("granularity", T),
                    ("filePath", T),
                    ("isStale", Bool),
                    ("fill", T),
                    ("hash", T),
                    ("summaryKey", T),
                ]));
                all
            }
        };
        let embedded = schema.properties.iter().find(|p| p.data_type == T);
        let embedded = embedded.expect("a text property").name.clone();
        schema.embedding.properties = vec![embedded];
        Mutation::CreateCollection(Box::new(schema))
    }

    /// Row `n`'s properties.
    pub fn properties(self, n: usize, random: &mut Random) -> Map<String, JsonValue> {
        let value = match self {
            Self::Memories => json!({
                "content": prose(random, 20, 200),
                "memoryId": uuid_of(random),
                "layer": format!("layer{}", few(random, 4)),
                "owner": format!("owner{}", few(random, 20)),
                "visibility": "private",
                "importance": Text::drawn(random),
                "tags": (0..few(random, 6))
                    .map(|_| format!("tag{}", few(random, 300)))
                    .collect::<Vec<_>>(),
                "deleted": false,
                "accessCount": few(random, 50),
                "createdAt": date(random),
                "lastAccessed": date(random),
                "source": "agent",
                "identityId": format!("identity{}", few(random, 20)),
                "sourceSessionId": uuid_of(random),
                "sourceMessageIds": (0..1 + few(random, 4))
                    .map(|_| uuid_of(random))
                    .collect::<Vec<_>>(),
                "recurrenceCount": few(random, 5),
                "lastRecurrenceAt": date(random),
                "eventTime": date(random),
            }),
            Self::Artifacts => json!({
                "artifactId": uuid_of(random),
                "text": prose(random, 200, 2_000),
                "textHash": format!("{}{}", uuid_of(random), uuid_of(random)),
            }),
            Self::CodeEntities => json!({
                "entityKey": uuid_of(random),
                "repoId": format!("repo{}", few(random, 30)),
                "qualifiedName": format!(
                    "crate::module{}::Type{}::function_{n}",
                    few(random, 200),
                    few(random, 40)
                ),
                "kind": format!("kind{}", few(random, 8)),
                "filePath": file_path(random),
                "startLine": few(random, 2_000),
                "endLine": few(random, 2_000),
                "fill": "7",
                "hash": format!("{}{}", uuid_of(random), uuid_of(random)),
            }),
            Self::CodeSummaries => json!({
                "summaryText": prose(random, 40, 150),
                "entityId": uuid_of(random),
                "repoId": format!("repo{}", few(random, 30)),
                "granularity": "function",
                "filePath": file_path(random),
                "isStale": false,
                "fill": "7",
                "hash": format!("{}{}", uuid_of(random), uuid_of(random)),
                "summaryKey": uuid_of(random),
            }),
        };
        value.as_object().expect("an object").clone()
    }
}
