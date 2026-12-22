#!/usr/bin/env bash
# Rules for limits-applied.sh.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"; trap 'rm -rf "$work"' EXIT
failed=0
expect() { # name expected base head
  local got
  printf '%b' "$3" > "$work/base"; printf '%b' "$4" > "$work/head"
  got="$("$here/limits-applied.sh" "$work/base" "$work/head")"
  if [ "$got" != "$(printf '%b' "$2")" ]; then
    echo "FAIL: $1: got [$got]" >&2; failed=1
  fi
}
expect "a raised limit is the base's" 'a\t2\t10' 'a\t2\t10\n' 'a\t99\t10\n'
expect "a new case brings its own limit" 'a\t2\t10\nb\t7\t5' 'a\t2\t10\n' 'a\t99\t10\nb\t7\t5\n'
expect "a dropped case is dropped" 'a\t2\t10' 'a\t2\t10\nb\t3\t5\n' 'a\t2\t10\n'
expect "comments and blanks are skipped, indented too" 'a\t2\t10' '# c\na\t2\t10\n' '  # note\n\n   \n# x\na\t8\t10\n'
exit "$failed"
