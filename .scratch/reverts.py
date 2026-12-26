# Scratch only (DW-1052): undo the flush-first fix's source and require its test to fail by assertion.
import re, subprocess, sys

def sh(command):
    return subprocess.run(command, shell=True, capture_output=True, text=True)

got = sh("git show f99d739995f2d46b06eaa706722f02ac52dd92e0 -- 'crates/*/src/*' | git apply -R")
assert got.returncode == 0, got.stderr
print(sh("git diff --stat").stdout)
got = sh("cargo test --locked -p vellev-node --test unflushed a_write_that_fits_once_the_unflushed_are_flushed_is_told_to_try_again 2>&1")
out = got.stdout
failed = re.search(r"test result: FAILED\. 0 passed; 1 failed", out) is not None
start = out.find("panicked at")
print(out[start:start + 900] if start >= 0 else out[-3000:])
sh("git checkout -q -- crates")
if not failed:
    sys.exit("NOT SHOWN: the test passed, or did not compile")
print("--- its test fails without the fix")
