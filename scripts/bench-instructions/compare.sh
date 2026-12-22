#!/usr/bin/env bash
# Compares the instructions each case's search ran on a base and on a head.
#
#   compare.sh LIMITS BASE BASE_AGAIN HEAD [HEAD_AGAIN]
#
# LIMITS is a tab-separated file of `case`, the most a case may rise over
# the base in percent, and the figure it is expected to be about. BASE,
# BASE_AGAIN and HEAD are directories holding `<case>.ir`, one integer
# each: BASE_AGAIN is the base run a second time, and HEAD_AGAIN, if given,
# the head, so that a count that moves between two runs of one commit is
# found out rather than believed.
#
# It fails, never passes, when a directory holds other cases than LIMITS
# names, when two runs of one commit differ by more than 0.1% in any case, or
# when a case rose over its limit. A figure more than 10% from the one
# expected is a warning: it moves with the runner image.
set -euo pipefail
limits="$1" base="$2" again="$3" head="$4" head_again="${5:-}"
failed=0
fail() { echo "FAIL: $*" >&2; failed=1; }

mapfile -t cases < <(grep -v '^#' "$limits" | grep -v '^[[:space:]]*$' | cut -f1)
[ "${#cases[@]}" -gt 0 ] || { echo "FAIL: $limits names no case" >&2; exit 1; }

dups="$(printf '%s\n' "${cases[@]}" | sort | uniq -d | tr '\n' ' ')"
[ -z "$dups" ] || { echo "FAIL: $limits names [$dups] twice" >&2; exit 1; }

dirs=("$base" "$again" "$head")
[ -z "$head_again" ] || dirs+=("$head_again")
for dir in "${dirs[@]}"; do
  found="$(cd "$dir" && { ls -1 ./*.ir 2>/dev/null || true; } | sed 's|^\./||; s|\.ir$||' | sort | tr '\n' ' ')"
  want="$(printf '%s\n' "${cases[@]}" | sort | tr '\n' ' ')"
  if [ "$found" != "$want" ]; then
    fail "$dir holds cases [$found], not the [$want] that $limits names"
  fi
done
[ "$failed" = 0 ] || exit 1

printf '%-28s %14s %14s %9s %7s\n' case base head rise limit
while IFS=$'\t' read -r name limit expected; do
  case "$name" in '#'* | '') continue ;; esac
  case "$limit" in '' | *[!0-9.]*) fail "$name: its limit '$limit' is not a number"; continue ;; esac
  case "$expected" in '' | *[!0-9]* | 0) fail "$name: its expected count '$expected' is not a positive integer"; continue ;; esac
  b="$(cat "$base/$name.ir")" a="$(cat "$again/$name.ir")" h="$(cat "$head/$name.ir")"
  ha="$h"
  [ -z "$head_again" ] || ha="$(cat "$head_again/$name.ir")"
  for figure in "$b" "$a" "$h" "$ha"; do
    case "$figure" in
      '' | *[!0-9]*) fail "$name: '$figure' is not a count"; continue 2 ;;
    esac
    [ "$figure" -gt 0 ] || { fail "$name: a count of zero"; continue 2; }
  done
  verdict="$(awk -v b="$b" -v a="$a" -v h="$h" -v ha="$ha" -v limit="$limit" -v expected="$expected" 'BEGIN {
    drift = (a > b ? a - b : b - a) / b * 100
    headdrift = (ha > h ? ha - h : h - ha) / h * 100
    if (headdrift > drift) drift = headdrift
    rise = (h - b) / b * 100
    off = (h > expected ? h - expected : expected - h) / expected * 100
    printf "%.6f %.6f %.1f", drift, rise, off
  }')"
  read -r drift rise off <<< "$verdict"
  printf '%-28s %14s %14s %8s%% %6s%%\n' "$name" "$b" "$h" "$rise" "$limit"
  if awk -v d="$drift" 'BEGIN { exit !(d > 0.1) }'; then
    fail "$name: two runs of one commit differ by $drift%, so the counts are not deterministic"
  fi
  if awk -v r="$rise" -v l="$limit" 'BEGIN { exit !(r > l) }'; then
    fail "$name: rose $rise%, over its limit of $limit%"
  fi
  if awk -v o="$off" 'BEGIN { exit !(o > 10) }'; then
    echo "warning: $name is $off% from the $expected expected; re-baseline limits.tsv on main" >&2
  fi
done < <(grep -Ev '^[[:space:]]*(#|$)' "$limits")
exit "$failed"
