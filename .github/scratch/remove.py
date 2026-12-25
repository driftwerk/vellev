"""Take one of pruning's checks out, to see its test fail. Scratch only."""
import sys

BACKUPS = "crates/vellev-storage/src/backups.rs"
CHECKS = {
    "reread-of-kept": (
        "if again.as_ref() != before.map(|(_, summary)| summary) {",
        "if again.is_none() && before.is_none() {",
    ),
    "unusable-refusal": ("if blocking.is_empty() {", "if true {"),
    "failed-read": (
        "                Err(error) => return Err(error),\n            };\n            match usable",
        "                Err(_) => continue,\n            };\n            match usable",
    ),
    "gone-when-read": ("read.gone = true;", ""),
    "tag-comparison": (
        ".retain(|key, (tag, _)| listed.get(key) == Some(&*tag));",
        ".retain(|key, _| listed.contains_key(key));",
    ),
    "md5-proof": (
        "Some(tag) if tag.proves(&bytes) => {",
        "Some(tag) if !bytes.is_empty() => {",
    ),
    "held-before-a-key": (
        "    still(held, tenant)?;\n    store.delete(key).await",
        "    let _ = (held, tenant);\n    store.delete(key).await",
    ),
}

old, new = CHECKS[sys.argv[1]]
source = open(BACKUPS).read()
assert source.count(old) == 1, (sys.argv[1], source.count(old))
open(BACKUPS, "w").write(source.replace(old, new))
