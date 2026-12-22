#!/usr/bin/env bash
# Whether a change needs the instruction gate: reads the paths it changes,
# one per line, and prints "needed" if any can alter the instructions a
# search runs (the code, the toolchain, the compiler's flags, the bench
# and its fixture, or the gate itself), else "not needed". The gate runs
# on every pull request and decides by this, so it can be a required
# check: a check filtered out by paths would never report.
set -euo pipefail
answer="not needed"
while IFS= read -r path; do
  case "$path" in
    crates/* | Cargo.toml | Cargo.lock | rust-toolchain.toml | .cargo/* | \
      rust-toolchain | scripts/bench-gate/* | scripts/bench-instructions/* | .github/workflows/bench-instructions.yml)
      answer=needed
      ;;
  esac
done
echo "$answer"
