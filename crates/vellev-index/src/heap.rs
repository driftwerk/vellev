//! What the standard collections and bitmaps take on the heap, as jemalloc
//! gives it out, which the node runs on: each allocation is rounded up to
//! its size class (resident accounting note, §2). `tests/heap.rs` holds
//! each figure to the allocator.

use roaring::RoaringBitmap;

/// The bytes jemalloc gives for a request of `bytes`.
pub fn classed(_bytes: usize) -> usize {
    0
}

/// What a `Vec<T>`, or a `String` with `T = u8`, of `capacity` takes.
pub fn vec_bytes<T>(_capacity: usize) -> usize {
    0
}

/// What a `HashMap<K, V>` that says `capacity` takes.
pub fn hash_map_bytes<K, V>(_capacity: usize) -> usize {
    0
}

/// How full a `BTreeMap`'s nodes are, which depends on how it was built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fill {
    /// Inserted one at a time: nodes split and may stay half full, as they
    /// do for ascending keys. The most bytes an entry can come to.
    Sparse,
    /// Built in one go from sorted entries: nodes are full.
    Dense,
}

/// What a `BTreeMap<K, V>` of `len` entries takes.
pub fn btree_bytes<K, V>(_len: usize, _fill: Fill) -> usize {
    0
}

/// What `bitmap` takes.
pub fn bitmap_bytes(_bitmap: &RoaringBitmap) -> usize {
    0
}
