//! What the standard collections and bitmaps take on the heap, as jemalloc
//! gives it out, which the node runs on: each allocation is rounded up to
//! its size class (resident accounting note, §2). `tests/heap.rs` holds
//! each figure to the allocator.

use std::mem::{align_of, size_of};

use roaring::RoaringBitmap;

/// The bytes jemalloc gives for a request of `bytes`.
pub fn classed(bytes: usize) -> usize {
    match bytes {
        0 => 0,
        1..=8 => 8,
        9..=128 => bytes.next_multiple_of(16),
        // Four classes to each doubling.
        _ => bytes.next_multiple_of(bytes.next_power_of_two() / 8),
    }
}

/// What a `Vec<T>`, or a `String` with `T = u8`, of `capacity` takes.
pub fn vec_bytes<T>(capacity: usize) -> usize {
    classed(capacity * size_of::<T>())
}

/// What a `HashMap<K, V>` that says `capacity` takes.
pub fn hash_map_bytes<K, V>(capacity: usize) -> usize {
    // As hashbrown lays a table out: a power of two of buckets, kept at
    // most seven eighths full past the smallest, then a control byte each
    // and a group's more.
    let buckets = match capacity {
        0 => return 0,
        1..=3 => 4,
        4..=7 => 8,
        _ => (capacity * 8 / 7).next_power_of_two(),
    };
    const GROUP: usize = 16;
    let entries = (buckets * size_of::<(K, V)>()).next_multiple_of(GROUP);
    classed(entries + buckets + GROUP)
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
pub fn btree_bytes<K, V>(len: usize, fill: Fill) -> usize {
    // A node has room for `ROOM` entries, and an internal one besides for
    // a child more than that. Split, as inserts split them, a node is left
    // with as few as half.
    const ROOM: usize = 11;
    let entries = match fill {
        Fill::Sparse => 6,
        Fill::Dense => ROOM,
    };
    if len == 0 {
        return 0;
    }
    let leaf = (size_of::<usize>() + ROOM * (size_of::<K>() + size_of::<V>()) + 4)
        .next_multiple_of(align_of::<usize>());
    let internal = leaf + (ROOM + 1) * size_of::<usize>();
    // Each node but the last gives one entry to the level above.
    let mut nodes = match len <= ROOM {
        true => 1,
        false => (len + 1).div_ceil(entries + 1),
    };
    let mut bytes = nodes * classed(leaf);
    while nodes > 1 {
        nodes = nodes.div_ceil(entries + 1);
        bytes += nodes * classed(internal);
    }
    bytes
}

/// What `bitmap` takes.
pub fn bitmap_bytes(bitmap: &RoaringBitmap) -> usize {
    /// A container: its key, and its store, the largest of which is a
    /// vector.
    const CONTAINER: usize = 40;
    /// What a vector grown an element at a time has room for.
    fn grown(len: usize) -> usize {
        match len {
            0 => 0,
            _ => len.next_power_of_two().max(4),
        }
    }
    let of = bitmap.statistics();
    let containers = classed(grown(of.n_containers as usize) * CONTAINER);
    // The statistics total each kind, so each array and run container is
    // taken for the mean of its kind.
    let each = |count: u32, total: usize, width: usize| match count {
        0 => 0,
        count => count as usize * classed(total.div_ceil(count as usize) * width),
    };
    // An array's bytes are said as four for each value it has room for,
    // though its values take two.
    let arrays = of.n_bytes_array_containers as usize / 4;
    // A run's are said by the runs it has, four bytes each, not its room.
    let runs = match of.n_run_containers {
        0 => 0,
        count => {
            let mean = (of.n_bytes_run_containers as usize / 4).div_ceil(count as usize);
            count as usize * grown(mean)
        }
    };
    containers
        + each(of.n_array_containers, arrays, 2)
        + each(of.n_run_containers, runs, 4)
        + of.n_bitset_containers as usize * classed(8 * 1024)
}
