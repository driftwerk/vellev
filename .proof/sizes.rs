use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
struct Counting;
static HELD: AtomicUsize = AtomicUsize::new(0);
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        HELD.fetch_add(l.size(), Ordering::SeqCst);
        System.alloc(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        HELD.fetch_sub(l.size(), Ordering::SeqCst);
        System.dealloc(p, l)
    }
}
#[global_allocator]
static A: Counting = Counting;
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Uuid([u8; 16]);
type RowKey = (u64, Uuid);
fn key(n: u128) -> RowKey { (0, Uuid(n.to_be_bytes())) }
fn main() {
    println!("RowKey {} bytes", std::mem::size_of::<RowKey>());
    for many in [10_000u128, 1_000_000] {
        for (order, scatter) in [("ascending", false), ("random", true)] {
            let at = |n: u128| if scatter { n.wrapping_mul(0x9E3779B97F4A7C15F39CC0605CEDC835) } else { n };
            let before = HELD.load(Ordering::SeqCst);
            let mut set = BTreeSet::new();
            for n in 0..many { set.insert(key(at(n))); }
            println!("BTreeSet {many} {order}: {:.1} bytes a key", (HELD.load(Ordering::SeqCst) - before) as f64 / set.len() as f64);
            drop(set);
            let before = HELD.load(Ordering::SeqCst);
            let mut list = Vec::new();
            for n in 0..many { list.push(key(at(n))); }
            println!("Vec {many} {order}: {:.1} bytes a key", (HELD.load(Ordering::SeqCst) - before) as f64 / list.len() as f64);
        }
    }
}
