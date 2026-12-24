"""Scratch: count what a committing write holds, waiting writes and the second live index."""
def edit(path, old, new):
    said = open(path).read()
    assert said.count(old) == 1, (path, old, said.count(old))
    open(path, "w").write(said.replace(old, new))

lib = "crates/vellev-storage/src/lib.rs"
open(lib, "a").write('''
pub mod dw1052 {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    #[derive(Debug)]
    pub struct Count(AtomicUsize, AtomicUsize);
    impl Count {
        const fn new() -> Self {
            Self(AtomicUsize::new(0), AtomicUsize::new(0))
        }
        pub fn add(&self, bytes: usize) {
            let now = self.0.fetch_add(bytes, Relaxed) + bytes;
            self.1.fetch_max(now, Relaxed);
        }
        pub fn sub(&self, bytes: usize) {
            self.0.fetch_sub(bytes, Relaxed);
        }
        /// Now, and the most since this was last asked.
        fn said(&self) -> (usize, usize) {
            let now = self.0.load(Relaxed);
            (now, self.1.swap(now, Relaxed))
        }
    }
    pub static REQUEST: Count = Count::new();
    pub static MADE: Count = Count::new();
    pub static OPS: Count = Count::new();
    pub static FRAME: Count = Count::new();
    pub static WAITING: Count = Count::new();
    pub static KEPT: Count = Count::new();
    #[derive(Debug)]
    pub struct Hold(&'static Count, usize);
    impl Hold {
        pub fn new(count: &'static Count, bytes: usize) -> Self {
            count.add(bytes);
            Self(count, bytes)
        }
    }
    impl Drop for Hold {
        fn drop(&mut self) {
            self.0.sub(self.1);
        }
    }
    pub fn said() -> String {
        [("request", &REQUEST), ("made", &MADE), ("ops", &OPS), ("frame", &FRAME), ("waiting", &WAITING), ("kept", &KEPT)]
            .iter()
            .map(|(name, count)| {
                let (now, most) = count.said();
                format!("{name}={now} {name}_most={most}")
            })
            .collect::<Vec<_>>()
            .join(" ")
    }
}
''')

partition = "crates/vellev-storage/src/partition.rs"
edit(partition, "        let batches = Arc::new(batches);\n        let receipt = |position, outcomes| Receipt {",
     "        let batches = Arc::new(batches);\n        let _request = crate::dw1052::Hold::new(&crate::dw1052::REQUEST, weight.bytes);\n        let receipt = |position, outcomes| Receipt {")
edit(partition, "        let now = std::time::SystemTime::now()\n            .duration_since(std::time::UNIX_EPOCH)\n            .map_or(0, |since| since.as_millis() as u64);\n        let at = self.partition.read(|state| state.stamp(now));\n        // Every request whose fate",
     """        let _made = crate::dw1052::Hold::new(&crate::dw1052::MADE, made.values().map(|vector| vector.len() * 4).sum());
        let _ops = crate::dw1052::Hold::new(&crate::dw1052::OPS, ops.iter().map(|op| match op {
            Op::Upsert { object, .. } => crate::state::object_bytes(object),
            _ => 0,
        }).sum());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as u64);
        let at = self.partition.read(|state| state.stamp(now));
        // Every request whose fate""")
edit(partition, "                let (encoded, bytes) = (turn.taken.elapsed(), frame.len());\n",
     "                let (encoded, bytes) = (turn.taken.elapsed(), frame.len());\n                let _frame = crate::dw1052::Hold::new(&crate::dw1052::FRAME, bytes);\n")

state = "crates/vellev-storage/src/state.rs"
edit(state, "pub(crate) struct Kept {\n    held: usize,", "pub(crate) struct Kept {\n    _counted: crate::dw1052::Hold,\n    held: usize,")
edit(state, "        Kept {\n            held,\n            rows: rows.len(),",
     """        let bytes = indexes.values().map(|index| tokenized_bytes(index) + match &index.vectors {
            Some(Vectors::Binary(codes)) => codes.resident(),
            _ => 0,
        }).sum();
        Kept {
            _counted: crate::dw1052::Hold::new(&crate::dw1052::KEPT, bytes),
            held,
            rows: rows.len(),""")

node = "crates/vellev-node/src/unflushed.rs"
edit(node, "        held.waiting += bytes;\n", "        held.waiting += bytes;\n        vellev_storage::dw1052::WAITING.add(bytes);\n")
edit(node, "        held.waiting -= self.bytes;\n", "        held.waiting -= self.bytes;\n        vellev_storage::dw1052::WAITING.sub(self.bytes);\n")
