"""Take out the check for a record gone when read. Scratch only."""

BACKUPS = "crates/vellev-storage/src/backups.rs"
source = open(BACKUPS).read()
assert source.count("        if gone {\n") == 1
open(BACKUPS, "w").write(source.replace("        if gone {\n", "        if gone && false {\n"))
