"""Take one part of a fix out, to show the test for it fails."""

import pathlib
import sys

NODE = "crates/vellev-node/src/lib.rs"
WRITER = "crates/vellev-storage/src/partition.rs"

CHANGES = {
    "nothing": None,
    # The maintenance loop learns nothing of the next try from a round.
    "no-wake-after-a-round": (
        NODE,
        "repair_at = repair_due(&work);",
        "repair_at = None;",
    ),
    # Nor from the opening.
    "no-wake-after-an-opening": (
        NODE,
        "let mut repair_at = repair_due(work);",
        "let mut repair_at = repair_due(work).filter(|_| false);",
    ),
    # A newer release's file is set aside without being counted.
    "newer-file-not-counted": (
        WRITER,
        "// Counted, so that those behind it get a round.\n"
        "                        self.index_given_up.fetch_add(1, Ordering::SeqCst);\n",
        "",
    ),
}

change = CHANGES[sys.argv[1]]
if change:
    name, old, new = change
    path = pathlib.Path(name)
    source = path.read_text()
    assert source.count(old) == 1, f"{source.count(old)} places to change, not one"
    path.write_text(source.replace(old, new))
