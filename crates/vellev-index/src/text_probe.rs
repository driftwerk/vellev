//! DW-1052 scratch, not for main: a segment's text in a compact form, made
//! either by draining today's index or directly from tokenized rows. A
//! measurement only: nothing searches the compact form, and it is held aside
//! until the test drops it. Off unless a test switches it on.
//!
//! The [`TextIndex`] left behind keeps each field's rows and lengths, and
//! holds no words.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Mutex;

use super::{
    Block, Field, FieldShape, Posting, TextIndex, Tokenized, TokenizedField, BLOCK, LEAST_POSTINGS,
};
use crate::heap;

/// Which form a build leaves the text in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Way {
    /// As without this module, and nothing counted.
    Off,
    /// Today's form, the rows decoded counted.
    Today,
    Convert,
    Direct,
}

static WAY: AtomicU8 = AtomicU8::new(0);
/// Segments decoded in the upper half, their rows in the lower: one word, so
/// that an allocator reads the two together.
static DECODED: AtomicU64 = AtomicU64::new(0);
static HELD: Mutex<Vec<Compact>> = Mutex::new(Vec::new());
/// Whether the start of a conversion is to be marked, and whether one began.
static MARKING: AtomicBool = AtomicBool::new(false);
static BEGUN: AtomicBool = AtomicBool::new(false);

/// Mark the next conversion's start, or stop marking. Clears the mark.
pub fn mark_conversion(on: bool) {
    BEGUN.store(false, Ordering::SeqCst);
    MARKING.store(on, Ordering::SeqCst);
}

/// Whether a marked conversion has begun. Allocates nothing.
pub fn converting() -> bool {
    BEGUN.load(Ordering::SeqCst)
}

/// How many of a small block's numbers a direct build holds at once.
const SMALL: usize = 16 * 1024;

/// A part ends before the word that would take it past this many postings,
const PART_POSTINGS: usize = 1 << 20;
/// or past this many bytes of reserved arrays, as asked for, not as the
/// allocator rounds them. A word larger than either has a part to itself.
const PART_BYTES: usize = 8 << 20;

pub fn set(way: Way) {
    WAY.store(way as u8, Ordering::SeqCst);
}

pub fn way() -> Way {
    match WAY.load(Ordering::SeqCst) {
        1 => Way::Today,
        2 => Way::Convert,
        3 => Way::Direct,
        _ => Way::Off,
    }
}

/// A segment of `rows` rows is decoded and about to be indexed.
pub fn decoded_segment(rows: usize) {
    if way() != Way::Off {
        DECODED.fetch_add((1 << 32) | rows as u64, Ordering::SeqCst);
    }
}

/// How many segments and rows are decoded. Allocates nothing.
pub fn decoded() -> (usize, usize) {
    let both = DECODED.load(Ordering::SeqCst);
    ((both >> 32) as usize, (both & 0xffff_ffff) as usize)
}

pub fn reset_decoded() {
    DECODED.store(0, Ordering::SeqCst);
}

/// How many compact indexes are held aside.
pub fn held() -> usize {
    HELD.lock().expect("held lock").len()
}

/// How many parts the compact indexes held aside are in. Allocates nothing.
pub fn held_parts() -> usize {
    let held = HELD.lock().expect("held lock");
    held.iter()
        .flat_map(|compact| &compact.fields)
        .map(|(_, field)| field.parts.len())
        .sum()
}

/// Free the compact indexes held aside.
pub fn drop_held() {
    let mut held = HELD.lock().expect("held lock");
    held.clear();
    held.shrink_to_fit();
}

/// Take what is held aside, for a test to compare.
pub fn take_held() -> Vec<Compact> {
    std::mem::take(&mut *HELD.lock().expect("held lock"))
}

/// A run of one property's words in order, each with the rows holding it, in
/// arrays made at their exact sizes. Its offsets and places count from its own
/// start.
#[derive(Debug, PartialEq)]
struct CompactPart {
    words: String,
    /// Where each word begins in `words`, and the end of the last.
    word_at: Vec<u32>,
    /// Where each word's postings begin, and the end of the last.
    starts: Vec<u32>,
    holders: Vec<u32>,
    /// 255 stands for that or more, told in `over`.
    frequencies: Vec<u8>,
    /// The postings of 255 or more, by place, ascending.
    over: Vec<(u32, u32)>,
    /// Where each word's blocks begin, and the end of the last.
    blocks_at: Vec<u32>,
    blocks: Vec<Block>,
}

impl CompactPart {
    fn with_room(room: Room) -> Self {
        let mut part = Self {
            words: String::with_capacity(room.bytes),
            word_at: Vec::with_capacity(room.words + 1),
            starts: Vec::with_capacity(room.words + 1),
            holders: Vec::with_capacity(room.postings),
            frequencies: Vec::with_capacity(room.postings),
            over: Vec::with_capacity(room.over),
            blocks_at: Vec::with_capacity(room.words + 1),
            blocks: Vec::with_capacity(room.blocks),
        };
        part.word_at.push(0);
        part.starts.push(0);
        part.blocks_at.push(0);
        part
    }

    fn len(&self) -> usize {
        self.starts.len() - 1
    }

    fn word(&self, word: usize) -> &str {
        &self.words[self.word_at[word] as usize..self.word_at[word + 1] as usize]
    }

    fn range(&self, word: usize) -> std::ops::Range<usize> {
        self.starts[word] as usize..self.starts[word + 1] as usize
    }

    fn frequency(&self, at: usize) -> u32 {
        match self.frequencies[at] {
            u8::MAX => match self.over.binary_search_by_key(&(at as u32), |over| over.0) {
                Ok(found) => self.over[found].1,
                Err(_) => u32::from(u8::MAX),
            },
            small => u32::from(small),
        }
    }

    fn find(&self, token: &str) -> Option<usize> {
        let (mut low, mut high) = (0, self.len());
        while low < high {
            let middle = low + (high - low) / 2;
            match self.word(middle).cmp(token) {
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
                std::cmp::Ordering::Equal => return Some(middle),
            }
        }
        None
    }

    fn bytes(&self) -> usize {
        heap::vec_bytes::<u8>(self.words.capacity())
            + heap::vec_bytes::<u32>(self.word_at.capacity())
            + heap::vec_bytes::<u32>(self.starts.capacity())
            + heap::vec_bytes::<u32>(self.holders.capacity())
            + heap::vec_bytes::<u8>(self.frequencies.capacity())
            + heap::vec_bytes::<(u32, u32)>(self.over.capacity())
            + heap::vec_bytes::<u32>(self.blocks_at.capacity())
            + heap::vec_bytes::<Block>(self.blocks.capacity())
    }
}

/// What a part, or one word of it, needs room for.
#[derive(Debug, Clone, Copy, Default)]
struct Room {
    words: usize,
    bytes: usize,
    postings: usize,
    blocks: usize,
    over: usize,
}

impl Room {
    /// The bytes of the arrays a part of this much reserves.
    fn reserved(&self) -> usize {
        self.bytes
            + 3 * std::mem::size_of::<u32>() * (self.words + 1)
            + (std::mem::size_of::<u32>() + 1) * self.postings
            + std::mem::size_of::<Block>() * self.blocks
            + std::mem::size_of::<(u32, u32)>() * self.over
    }

    fn plus(self, other: Self) -> Self {
        Self {
            words: self.words + other.words,
            bytes: self.bytes + other.bytes,
            postings: self.postings + other.postings,
            blocks: self.blocks + other.blocks,
            over: self.over + other.over,
        }
    }
}

/// The room each part needs, from each word's, in word order. A property with
/// no words has one empty part.
fn cuts(words: impl Iterator<Item = Room>) -> Vec<Room> {
    let mut parts = Vec::new();
    let mut part = Room::default();
    for word in words {
        let with = part.plus(word);
        if part.words > 0 && (with.postings > PART_POSTINGS || with.reserved() > PART_BYTES) {
            parts.push(part);
            part = word;
        } else {
            part = with;
        }
    }
    parts.push(part);
    parts
}

/// One property's words in order, in one or more parts.
#[derive(Debug, PartialEq)]
struct CompactField {
    parts: Vec<CompactPart>,
}

impl CompactField {
    /// How many words.
    fn len(&self) -> usize {
        self.parts.iter().map(CompactPart::len).sum()
    }

    /// Every word's part and place in it, in word order.
    fn words(&self) -> impl Iterator<Item = (&CompactPart, usize)> {
        self.parts
            .iter()
            .flat_map(|part| (0..part.len()).map(move |word| (part, word)))
    }

    /// The part holding `token`, found by the parts' first words, and its
    /// place there.
    fn find(&self, token: &str) -> Option<(&CompactPart, usize)> {
        let after = self
            .parts
            .partition_point(|part| part.len() > 0 && part.word(0) <= token);
        let part = &self.parts[after.checked_sub(1)?];
        part.find(token).map(|word| (part, word))
    }

    fn bytes(&self) -> usize {
        heap::vec_bytes::<CompactPart>(self.parts.capacity())
            + self.parts.iter().map(CompactPart::bytes).sum::<usize>()
    }
}

/// One collection's text of one segment, compact, by property in name order.
#[derive(Debug, PartialEq)]
pub struct Compact {
    fields: Vec<(String, CompactField)>,
}

/// What a vector grown a push at a time has room for at `len` entries of four
/// or eight bytes.
fn grown(len: usize) -> usize {
    len.next_power_of_two().max(4)
}

impl Compact {
    /// How many parts each property is in.
    pub fn parts(&self) -> Vec<usize> {
        self.fields
            .iter()
            .map(|(_, field)| field.parts.len())
            .collect()
    }

    pub fn bytes(&self) -> usize {
        self.fields.iter().map(|(_, field)| field.bytes()).sum()
    }

    /// The rows holding `token` in `property`, `text` having the rows and
    /// lengths.
    pub fn holding(&self, text: &TextIndex, property: &str, token: &str) -> Vec<Posting> {
        let found = self.fields.iter().find(|(name, _)| name == property);
        let (Some((_, field)), Some(kept)) = (found, text.fields.get(property)) else {
            return Vec::new();
        };
        let Some((part, word)) = field.find(token) else {
            return Vec::new();
        };
        part.range(word)
            .map(|at| {
                let holder = part.holders[at] as usize;
                Posting {
                    row: kept.rows[holder],
                    frequency: part.frequency(at),
                    length: kept.lengths[holder],
                }
            })
            .collect()
    }

    /// Whether this, with the rows and lengths `kept`, holds just what
    /// `today` does: every word's rows, frequencies, lengths and block
    /// bounds.
    pub fn same_as(&self, kept: &TextIndex, today: &TextIndex) -> bool {
        self.fields.len() == today.fields.len()
            && self.fields.iter().all(|(name, field)| {
                let (Some(of), Some(left)) = (today.fields.get(name), kept.fields.get(name)) else {
                    return false;
                };
                of.rows == left.rows
                    && of.lengths == left.lengths
                    && of.postings.len() == field.len()
                    && of.postings.iter().all(|(token, postings)| {
                        let Some((part, word)) = field.find(token) else {
                            return false;
                        };
                        let blocks =
                            part.blocks_at[word] as usize..part.blocks_at[word + 1] as usize;
                        part.holders[part.range(word)] == postings.holders[..]
                            && part
                                .range(word)
                                .map(|at| part.frequency(at))
                                .eq(postings.frequencies.iter().copied())
                            && part.blocks[blocks] == postings.blocks[..]
                    })
            })
    }

    /// The walk a merge's estimate makes over every word and holder, as
    /// [`TextIndex::shapes`] makes it over today's form.
    fn walk(&self, text: &TextIndex, every: usize, tokens: &mut [usize]) {
        const HELD_EACH: usize = std::mem::size_of::<(String, u32)>();
        for (name, of) in &self.fields {
            let Some(field) = text.fields.get(name) else {
                continue;
            };
            let mut shape = FieldShape {
                tokens: of.len(),
                ..FieldShape::default()
            };
            let mut postings = field.rows.capacity() * 4 + field.lengths.capacity() * 4;
            shape.per_row = vec![0u32; field.rows.len()];
            shape.row_bytes = vec![0u32; field.rows.len()];
            for (part, word) in of.words() {
                let token = part.word(word);
                shape.vocabulary.add(token);
                shape.token_bytes += token.len();
                let holders = &part.holders[part.range(word)];
                shape.holders += holders.len();
                for holder in holders {
                    if let Some(count) = shape.per_row.get_mut(*holder as usize) {
                        *count = count.saturating_add(1);
                    }
                    if let Some(bytes) = shape.row_bytes.get_mut(*holder as usize) {
                        let token = u32::try_from(HELD_EACH + token.len()).unwrap_or(u32::MAX);
                        *bytes = bytes.saturating_add(token);
                    }
                }
                postings += 2 * grown(holders.len()) * 4
                    + grown(holders.len().div_ceil(BLOCK)) * std::mem::size_of::<Block>();
            }
            shape.postings = postings.saturating_sub(shape.tokens * LEAST_POSTINGS);
            for (row, bytes) in field.rows.iter().zip(&shape.row_bytes) {
                if let Some(tokens) = tokens.get_mut(*row as usize / every) {
                    *tokens += *bytes as usize;
                }
            }
            std::hint::black_box(&shape);
        }
    }

    fn keep(mut self, text: &TextIndex, every: usize, tokens: &mut [usize]) {
        self.fields.sort_by(|a, b| a.0.cmp(&b.0));
        self.walk(text, every, tokens);
        HELD.lock().expect("held lock").push(self);
    }
}

/// Drain `text`'s words into the compact form, leaving its rows and lengths,
/// walk it and hold it aside. Each word's postings are freed once copied.
pub fn convert(text: &mut TextIndex, every: usize, tokens: &mut [usize]) {
    if MARKING.load(Ordering::SeqCst) {
        BEGUN.store(true, Ordering::SeqCst);
    }
    let mut fields = Vec::with_capacity(text.fields.len());
    for (name, field) in &mut text.fields {
        let mut words: Vec<_> = std::mem::take(&mut field.postings).into_iter().collect();
        words.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let rooms = cuts(words.iter().map(|(word, of)| {
            Room {
                words: 1,
                bytes: word.len(),
                postings: of.holders.len(),
                blocks: of.blocks.len(),
                over: of
                    .frequencies
                    .iter()
                    .filter(|frequency| **frequency >= u32::from(u8::MAX))
                    .count(),
            }
        }));
        let mut parts = Vec::with_capacity(rooms.len());
        let mut words = words.into_iter();
        for room in rooms {
            let mut made = CompactPart::with_room(room);
            for (word, of) in words.by_ref().take(room.words) {
                made.words.push_str(&word);
                made.word_at.push(made.words.len() as u32);
                for frequency in &of.frequencies {
                    let small = u8::try_from(*frequency).unwrap_or(u8::MAX);
                    if small == u8::MAX {
                        made.over.push((made.frequencies.len() as u32, *frequency));
                    }
                    made.frequencies.push(small);
                }
                made.holders.extend_from_slice(&of.holders);
                made.starts.push(made.holders.len() as u32);
                made.blocks.extend_from_slice(&of.blocks);
                made.blocks_at.push(made.blocks.len() as u32);
            }
            parts.push(made);
        }
        fields.push((name.clone(), CompactField { parts }));
    }
    Compact { fields }.keep(text, every, tokens);
}

/// One property as a direct build gathers it.
#[derive(Debug, Default)]
struct Gathered {
    rows: Vec<u32>,
    lengths: Vec<u32>,
    /// Each word's number, in the order first seen.
    numbers: HashMap<String, u32>,
    /// How many rows hold each word, by its number.
    counts: Vec<u32>,
    /// How many rows hold a word 255 times or more, by its number.
    often: HashMap<u32, usize>,
    /// Row after row: how many words, then each word's number and how often.
    small: Vec<Vec<u32>>,
    token_bytes: usize,
    holders: usize,
    tokenized_bytes: usize,
}

/// A segment's text being built directly: each row split once.
#[derive(Debug, Default)]
pub struct Builder {
    fields: Vec<(String, Gathered)>,
}

impl Builder {
    /// Take row `row`; rows come in ascending order.
    pub fn push(&mut self, row: u32, tokenized: Tokenized) {
        for TokenizedField {
            name,
            length,
            frequencies,
        } in tokenized.fields
        {
            let at = match self.fields.iter().position(|(of, _)| *of == name) {
                Some(at) => at,
                None => {
                    self.fields.push((name, Gathered::default()));
                    self.fields.len() - 1
                }
            };
            let field = &mut self.fields[at].1;
            field.rows.push(row);
            field.lengths.push(length);
            let needs = 1 + 2 * frequencies.len();
            let full = field
                .small
                .last()
                .is_none_or(|block| block.capacity() - block.len() < needs);
            if full {
                field.small.push(Vec::with_capacity(needs.max(SMALL)));
            }
            let Some(block) = field.small.last_mut() else {
                continue;
            };
            block.push(frequencies.len() as u32);
            for (token, frequency) in frequencies {
                let bytes = token.len();
                let next = field.numbers.len() as u32;
                let number = *field.numbers.entry(token).or_insert(next);
                if number == next {
                    field.counts.push(0);
                    field.token_bytes += bytes;
                }
                field.counts[number as usize] += 1;
                if frequency >= u32::from(u8::MAX) {
                    *field.often.entry(number).or_default() += 1;
                }
                field.holders += 1;
                field.tokenized_bytes += std::mem::size_of::<(String, u32)>() + bytes;
                block.push(number);
                block.push(frequency);
            }
        }
    }

    /// Size the arrays exactly, fill them in row order, freeing each small
    /// block once read, walk them and hold them aside. Gives back the index
    /// of rows and lengths.
    pub fn finish(self, every: usize, tokens: &mut [usize]) -> TextIndex {
        let mut text = TextIndex::default();
        let mut fields = Vec::with_capacity(self.fields.len());
        for (name, gathered) in self.fields {
            let Gathered {
                rows,
                lengths,
                numbers,
                counts,
                often,
                small,
                token_bytes,
                holders,
                tokenized_bytes,
            } = gathered;
            let mut words: Vec<(String, u32)> = numbers.into_iter().collect();
            words.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let rooms = cuts(words.iter().map(|(word, number)| {
                let count = counts[*number as usize] as usize;
                Room {
                    words: 1,
                    bytes: word.len(),
                    postings: count,
                    blocks: count.div_ceil(BLOCK),
                    over: often.get(number).copied().unwrap_or(0),
                }
            }));
            // All at once: the rows fill them in any order of words.
            let mut parts: Vec<CompactPart> = rooms
                .iter()
                .map(|room| CompactPart::with_room(*room))
                .collect();
            // Where each word's next posting goes, by its number: the part
            // and the place in it.
            let mut next = vec![(0u32, 0u32); words.len()];
            let mut words = words.into_iter();
            for (at, (part, room)) in parts.iter_mut().zip(&rooms).enumerate() {
                let mut start = 0;
                for (word, number) in words.by_ref().take(room.words) {
                    part.words.push_str(&word);
                    part.word_at.push(part.words.len() as u32);
                    next[number as usize] = (at as u32, start);
                    start += counts[number as usize];
                    part.starts.push(start);
                }
                part.holders.resize(room.postings, 0);
                part.frequencies.resize(room.postings, 0);
            }
            drop(words);
            let mut holder = 0;
            for block in small {
                let mut at = 0;
                while at < block.len() {
                    let held = block[at] as usize;
                    at += 1;
                    for pair in block[at..at + 2 * held].as_chunks::<2>().0 {
                        let (part, place) = next[pair[0] as usize];
                        next[pair[0] as usize].1 += 1;
                        let part = &mut parts[part as usize];
                        part.holders[place as usize] = holder;
                        let small = u8::try_from(pair[1]).unwrap_or(u8::MAX);
                        part.frequencies[place as usize] = small;
                        if small == u8::MAX {
                            part.over.push((place, pair[1]));
                        }
                    }
                    at += 2 * held;
                    holder += 1;
                }
            }
            for made in &mut parts {
                made.over.sort_unstable();
                for word in 0..made.len() {
                    let range = made.range(word);
                    for first in range.clone().step_by(BLOCK) {
                        let mut bound = Block {
                            max_frequency: 0,
                            min_length: u32::MAX,
                        };
                        for place in first..range.end.min(first + BLOCK) {
                            bound.max_frequency = bound.max_frequency.max(made.frequency(place));
                            let length = lengths[made.holders[place] as usize];
                            bound.min_length = bound.min_length.min(length);
                        }
                        made.blocks.push(bound);
                    }
                    made.blocks_at.push(made.blocks.len() as u32);
                }
            }
            text.fields.insert(
                name.clone(),
                Field {
                    rows,
                    lengths,
                    postings: HashMap::new(),
                    token_bytes,
                    holders,
                    tokenized_bytes,
                },
            );
            fields.push((name, CompactField { parts }));
        }
        Compact { fields }.keep(&text, every, tokens);
        text
    }
}
