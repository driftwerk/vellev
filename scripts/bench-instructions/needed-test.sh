#!/usr/bin/env bash
# The rule the instruction gate is run by. Run before the gate decides.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
failed=0
expect() {
  local want="$1"
  shift
  local got
  got="$(printf '%s\n' "$@" | "$here/needed.sh")"
  if [ "$got" != "$want" ]; then
    echo "expected '$want' for: $*, got '$got'" >&2
    failed=1
  fi
}
for path in \
  crates/vellev-storage/src/search.rs crates/vellev-index/src/vector.rs crates/vellev-core/src/lib.rs \
  crates/vellev-storage/benches/search_instructions.rs crates/vellev-storage/benches/limits.tsv \
  Cargo.toml Cargo.lock rust-toolchain.toml .cargo/config.toml rust-toolchain scripts/bench-gate/changed.sh \
  scripts/bench-instructions/compare.sh .github/workflows/bench-instructions.yml; do
  expect needed "$path"
  expect needed README.md "$path"
done
expect "not needed" README.md docs/runbook.md
expect "not needed" .github/workflows/ci.yml Dockerfile
expect "not needed" scripts/bench-instructions.notes crates.md
expect "not needed"
exit "$failed"
