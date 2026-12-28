//! DW-1052 scratch, not for main: a segment's text in a compact form, made
//! either by draining today's index or directly from tokenized rows. A
//! measurement only: nothing searches the compact form, and it is held aside
//! until the test drops it. Off unless a test switches it on.
//!
//! The [`TextIndex`] left behind keeps each field's rows and lengths, and
//! holds no words.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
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

/// How many of a small block's numbers a direct build holds at once.
const SMALL: usize = 16 * 1024;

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

/// One property's words in order, each with the rows holding it, in arrays
/// made at their exact sizes.
#[derive(Debug, PartialEq)]
struct CompactField {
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

impl CompactField {
    /// Room for `words` words of `bytes` of text and `postings` postings.
    fn with_room(words: usize, bytes: usize, postings: usize, blocks: usize) -> Self {
        let mut field = Self {
            words: String::with_capacity(bytes),
            word_at: Vec::with_capacity(words + 1),
            starts: Vec::with_capacity(words + 1),
            holders: Vec::with_capacity(postings),
            frequencies: Vec::with_capacity(postings),
            over: Vec::new(),
            blocks_at: Vec::with_capacity(words + 1),
            blocks: Vec::with_capacity(blocks),
        };
        field.word_at.push(0);
        field.starts.push(0);
        field.blocks_at.push(0);
        field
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
        let Some(word) = field.find(token) else {
            return Vec::new();
        };
        field
            .range(word)
            .map(|at| {
                let holder = field.holders[at] as usize;
                Posting {
                    row: kept.rows[holder],
                    frequency: field.frequency(at),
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
                        let Some(word) = field.find(token) else {
                            return false;
                        };
                        let blocks = field.blocks_at[word] as usize
                            ..field.blocks_at[word + 1] as usize;
                        field.holders[field.range(word)] == postings.holders[..]
                            && field
                                .range(word)
                                .map(|at| field.frequency(at))
                                .eq(postings.frequencies.iter().copied())
                            && field.blocks[blocks] == postings.blocks[..]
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
            for word in 0..of.len() {
                let token = of.word(word);
                shape.vocabulary.add(token);
                shape.token_bytes += token.len();
                let holders = &of.holders[of.range(word)];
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
    let mut fields = Vec::with_capacity(text.fields.len());
    for (name, field) in &mut text.fields {
        let mut words: Vec<_> = std::mem::take(&mut field.postings).into_iter().collect();
        words.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let bytes = words.iter().map(|(word, _)| word.len()).sum();
        let postings = words.iter().map(|(_, of)| of.holders.len()).sum();
        let blocks = words.iter().map(|(_, of)| of.blocks.len()).sum();
        let mut made = CompactField::with_room(words.len(), bytes, postings, blocks);
        for (word, of) in words {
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
        made.over.shrink_to_fit();
        fields.push((name.clone(), made));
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
                small,
                token_bytes,
                holders,
                tokenized_bytes,
            } = gathered;
            let mut words: Vec<(String, u32)> = numbers.into_iter().collect();
            words.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let blocks = counts
                .iter()
                .map(|count| (*count as usize).div_ceil(BLOCK))
                .sum();
            let mut made = CompactField::with_room(words.len(), token_bytes, holders, blocks);
            // Where each word's next posting goes, by its number.
            let mut next = vec![0u32; words.len()];
            let mut start = 0;
            for (word, number) in words {
                made.words.push_str(&word);
                made.word_at.push(made.words.len() as u32);
                next[number as usize] = start;
                start += counts[number as usize];
                made.starts.push(start);
            }
            made.holders.resize(holders, 0);
            made.frequencies.resize(holders, 0);
            let mut holder = 0;
            for block in small {
                let mut at = 0;
                while at < block.len() {
                    let held = block[at] as usize;
                    at += 1;
                    for pair in block[at..at + 2 * held].chunks_exact(2) {
                        let place = next[pair[0] as usize] as usize;
                        next[pair[0] as usize] += 1;
                        made.holders[place] = holder;
                        let small = u8::try_from(pair[1]).unwrap_or(u8::MAX);
                        made.frequencies[place] = small;
                        if small == u8::MAX {
                            made.over.push((place as u32, pair[1]));
                        }
                    }
                    at += 2 * held;
                    holder += 1;
                }
            }
            made.over.sort_unstable();
            made.over.shrink_to_fit();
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
            fields.push((name, made));
        }
        Compact { fields }.keep(&text, every, tokens);
        text
    }
}
