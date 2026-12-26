# SCRATCH: removes only the overall bound from `refuses`; the failing
# tenant's share stays.
import pathlib

path = pathlib.Path("crates/vellev-node/src/unflushed.rs")
source = path.read_text()
for old, new in [
    ("                        || total >= limit\n", ""),
    (
        "look.over && look.free >= self.worth() || look.free > 0 && total >= limit,",
        "look.over && look.free >= self.worth(),",
    ),
]:
    assert source.count(old) == 1, (old, source.count(old))
    source = source.replace(old, new)
path.write_text(source)
