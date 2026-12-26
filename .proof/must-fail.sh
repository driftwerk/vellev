#!/usr/bin/env bash
# DW-1052 throwaway. Usage: must-fail.sh FIX "PACKAGE TARGET TEST"...
# Takes FIX out and requires every TEST to run and fail.
set -u
fix=$1
shift
git checkout -q -- crates
python3 -I .proof/revert.py "$fix" || exit 1
git diff --stat
bad=0
for spec in "$@"; do
  read -r package target test <<<"$spec"
  flags=(--lib)
  [ "$target" = lib ] || flags=(--test "$target")
  cargo test --locked -p "$package" "${flags[@]}" "$test" >run.log 2>&1
  cat run.log
  if grep -qF 'test result: FAILED. 0 passed; 1 failed' run.log; then
    echo "PROOF $fix: $test FAILED without the fix"
  else
    echo "PROOF $fix: $test DID NOT FAIL (passed, not run, or did not build)"
    bad=1
  fi
done
git checkout -q -- crates
exit $bad
