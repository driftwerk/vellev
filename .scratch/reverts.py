# Scratch only (DW-1052): undo one thing, run its test, and require that test to fail by assertion.
import pathlib, re, subprocess, sys

def sh(command):
    return subprocess.run(command, shell=True, capture_output=True, text=True)

def edit(path, old, new):
    p = pathlib.Path(path)
    s = p.read_text()
    assert s.count(old) == 1, (path, old, s.count(old))
    p.write_text(s.replace(old, new))

def unfix(commit):
    got = sh(f"git show {commit} -- 'crates/*/src/*' | git apply -R")
    assert got.returncode == 0, got.stderr

def l3():
    p = pathlib.Path("crates/vellev-node/src/unflushed.rs")
    s, n = re.subn(r"self\.own_writes\.fetch_add\(1, Ordering::Relaxed\);\s*return Err\(Refusal::Refused\(NodeError::OwnWrites \{[^}]*\}\)\);",
                   "return Err(Refusal::Refused(self.full(work)));", p.read_text())
    assert n == 1, n
    p.write_text(s)

U = "crates/vellev-node/src/unflushed.rs"
CASES = [
    ("L3 own counter and wording", l3, "--test unflushed a_write_still_committing_counts_against_the_capacity"),
    ("corrects looked up again", lambda: unfix("50cff53f"), "--test unflushed a_write_whose_row_was_deleted_as_it_was_embedded_is_judged_as_new"),
    ("answered not counted", lambda: unfix("6355c8f1"), "--test unflushed a_write_answered_after_all_is_not_counted_as_refused"),
    ("L4 the draft's own error", lambda: unfix("3f886762"), "--test unflushed a_write_that_cannot_be_made_says_why_on_a_full_tenant"),
    ("L1 the three constants, at 10%", lambda: edit("crates/vellev-storage/src/partition.rs", "RECLAIMED_STALE: f64 = 0.05", "RECLAIMED_STALE: f64 = 0.10"),
     "--lib what_reclaiming_leaves_fits_beside_the_corrections"),
    ("L2 waiting counted again as coming", lambda: edit(U, "let own = waiting.as_ref().map_or(0, |waiting| waiting.bytes);", "let own = 0;"),
     "--test unflushed an_embedded_write_of_more_than_half_the_room_is_taken"),
]

bad = []
for name, undo, test in CASES:
    print(f"=== {name}", flush=True)
    undo()
    got = sh(f"cargo test --locked -p vellev-node {test} 2>&1")
    out = got.stdout
    failed = re.search(r"test result: FAILED\. 0 passed; 1 failed", out) is not None
    start = out.find("panicked at")
    print(out[start:start + 700] if start >= 0 else out[-3000:], flush=True)
    print(f"--- {name}: {'its test fails' if failed else 'NOT SHOWN (passed, or did not compile)'}", flush=True)
    if not failed:
        bad.append(name)
    sh("git checkout -q -- crates")
if bad:
    sys.exit(f"not shown: {bad}")
