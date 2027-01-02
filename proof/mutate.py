"""Take one part of the index repair's changes out, for a proof run only."""
import sys

PATH = "crates/vellev-storage/src/partition.rs"
CHANGES = {
    "nothing": [],
    "stops-not-counted": [
        ("let until = Instant::now() + index_wait(stops);",
         "let _ = stops;\n        let until = Instant::now() + INDEX_REPAIR_AGAIN;"),
    ],
    "left-by-key-only": [
        ("""fn left_as(unindexed: &crate::state::Unindexed) -> (String, Option<String>) {
    (unindexed.key.clone(), unindexed.listed.clone())
}""",
         """fn left_as(unindexed: &crate::state::Unindexed) -> (String, Option<String>) {
    (unindexed.key.clone(), None)
}"""),
    ],
    "not-kept": [
        ("""        let _keeping = self.keep(&SegmentMeta {
            index: Some(name.clone()),
            ..meta
        });
""", ""),
    ],
}

change = sys.argv[1]
text = open(PATH).read()
for old, new in CHANGES[change]:
    assert text.count(old) == 1, (change, old, text.count(old))
    text = text.replace(old, new)
open(PATH, "w").write(text)
