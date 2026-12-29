"""Take one behaviour out of partition.rs, to show the test for it fails."""

import pathlib
import sys

CHANGES = {
    "nothing": None,
    # A segment whose repair failed is chosen again on the very next pass.
    "failed-does-not-wait": (
        ".is_some_and(|(_, until)| *until > now)",
        ".is_some_and(|(_, until)| *until > now && false)",
    ),
    # A refusal for room holds no later pass off.
    "refused-does-not-wait": (
        "if lock(&self.index_held_off).is_some_and(|until| until > Instant::now()) {",
        "if lock(&self.index_held_off).is_some_and(|until| until > Instant::now() && false) {",
    ),
    # A read copy keeps the segment as it held it, whatever index is now named.
    "follower-keeps-old": (
        "return self.taking_index(loaded, index, &meta.key, &catalog).await;",
        "return self.taking_index(loaded.clone(), index, &meta.key, &catalog).await.map(|_| loaded);",
    ),
}

change = CHANGES[sys.argv[1]]
if change:
    old, new = change
    path = pathlib.Path("crates/vellev-storage/src/partition.rs")
    source = path.read_text()
    assert source.count(old) == 1, f"{source.count(old)} places to change, not one"
    path.write_text(source.replace(old, new))
