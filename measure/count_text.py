"""Scratch: count rows in finished and unfinished text indexes, and finished ones' bytes."""
def edit(path, old, new):
    said = open(path).read()
    assert said.count(old) == 1, (path, old, said.count(old))
    open(path, "w").write(said.replace(old, new))

text = "crates/vellev-index/src/text.rs"
edit(text, "    fields: HashMap<String, Field>,\n}\n\n/// One row's searchable text,",
     "    fields: HashMap<String, Field>,\n    seen: Counted,\n}\n\n/// One row's searchable text,")
open(text, "a").write('''
pub mod counted {
    use std::sync::atomic::{AtomicIsize, Ordering::Relaxed};
    pub static UNFINISHED_ROWS: AtomicIsize = AtomicIsize::new(0);
    pub static FINISHED_ROWS: AtomicIsize = AtomicIsize::new(0);
    pub static FINISHED_BYTES: AtomicIsize = AtomicIsize::new(0);
    pub fn said() -> String {
        format!("unfinished_rows={} finished_rows={} finished_bytes={}",
            UNFINISHED_ROWS.load(Relaxed), FINISHED_ROWS.load(Relaxed), FINISHED_BYTES.load(Relaxed))
    }
}

#[derive(Debug, Default)]
struct Counted {
    rows: isize,
    bytes: isize,
    finished: bool,
}

impl Counted {
    fn add(&self, sign: isize) {
        use std::sync::atomic::Ordering::Relaxed;
        if self.finished {
            counted::FINISHED_ROWS.fetch_add(sign * self.rows, Relaxed);
            counted::FINISHED_BYTES.fetch_add(sign * self.bytes, Relaxed);
        } else {
            counted::UNFINISHED_ROWS.fetch_add(sign * self.rows, Relaxed);
        }
    }
}

impl Clone for Counted {
    fn clone(&self) -> Self {
        let copy = Self { rows: self.rows, bytes: self.bytes, finished: self.finished };
        copy.add(1);
        copy
    }
}

impl PartialEq for Counted {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.add(-1);
    }
}

impl TextIndex {
    pub fn finish_counting(&mut self) {
        let bytes = self.resident() as isize;
        self.seen.add(-1);
        self.seen.bytes = bytes;
        self.seen.finished = true;
        self.seen.add(1);
    }
}
''')
said = open(text).read()
at = said.index("pub fn insert_tokenized(")
brace = said.index("{\n", at) + 2
said = said[:brace] + "        self.seen.rows += 1;\n        counted::UNFINISHED_ROWS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);\n" + said[brace:]
open(text, "w").write(said)
edit("crates/vellev-storage/src/state.rs",
     "    for (collection, text) in texts {\n        indexes.entry(collection).or_default().text = text;",
     "    for (collection, mut text) in texts {\n        text.finish_counting();\n        indexes.entry(collection).or_default().text = text;")
