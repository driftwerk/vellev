#!/usr/bin/env bash
# The limits a pull request is held to: `limits-applied.sh BASE HEAD` prints
# the head's cases, each with the base's line where the base has the case
# and the head's only where it is new. So a pull request cannot pass by
# raising a limit of its own, and one that adds or drops a case is still
# measured by the cases it has.
set -euo pipefail
base="$1" head="$2"
live() { grep -Ev '^[[:space:]]*(#|$)' "$1" || true; }
live "$head" | awk -F'\t' -v base_lines="$(live "$base")" '
  BEGIN {
    n = split(base_lines, lines, "\n")
    for (i = 1; i <= n; i++) { split(lines[i], f, "\t"); kept[f[1]] = lines[i] }
  }
  { print ($1 in kept) ? kept[$1] : $0 }'
