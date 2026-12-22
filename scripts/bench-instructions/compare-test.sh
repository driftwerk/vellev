#!/usr/bin/env bash
# The rules the instruction gate's comparison keeps: written first. Each
# failing case names the message it must fail with, so a script that
# crashes does not pass as one that refused.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
failed=0

limits="$work/limits.tsv"
printf '# case\tlimit\texpected\nalpha\t2\t1000000\nbeta\t5\t2000000\n' > "$limits"

# make DIR ALPHA BETA
make() {
  mkdir -p "$1"
  printf '%s' "$2" > "$1/alpha.ir"
  printf '%s' "$3" > "$1/beta.ir"
}
# run LIMITS BASE AGAIN HEAD [HEAD_AGAIN]: sets $got and $said
run() {
  got=pass
  "$here/compare.sh" "$@" > "$work/out" 2> "$work/err" || got=fail
  said="$(cat "$work/out" "$work/err")"
}
pass() {
  local name="$1"
  shift
  run "$limits" "$@"
  if [ "$got" != pass ]; then
    echo "$name: expected a pass, got a failure: $said" >&2
    failed=1
  fi
}
# refuse NAME MESSAGE DIRS...: must fail, saying MESSAGE
refuse() {
  local name="$1" message="$2"
  shift 2
  run "$limits" "$@"
  if [ "$got" != fail ] || ! grep -q -- "$message" <<< "$said"; then
    echo "$name: expected a failure saying '$message', got $got: $said" >&2
    failed=1
  fi
}

make "$work/base" 1000000 2000000
make "$work/same" 1000000 2000000
make "$work/under" 1015000 2030000
make "$work/at" 1020000 2000000
make "$work/over" 1020100 2000000
make "$work/beta-over" 1000000 2110000
make "$work/beta-at" 1000000 2100000
make "$work/faster" 900000 1800000
make "$work/wobble" 1002000 2000000

pass "a head identical to its base passes" "$work/base" "$work/same" "$work/same"
pass "a rise under each limit passes" "$work/base" "$work/same" "$work/under"
pass "a rise exactly at the limit passes" "$work/base" "$work/same" "$work/at"
pass "a head that runs fewer instructions passes" "$work/base" "$work/same" "$work/faster"
pass "a case's own limit is its own (beta may rise 5%)" "$work/base" "$work/same" "$work/beta-at"
refuse "a rise just over the limit of one case fails" "alpha: rose" "$work/base" "$work/same" "$work/over"
refuse "a rise over the other case's own limit fails" "beta: rose" "$work/base" "$work/same" "$work/beta-over"
refuse "two runs of the base that differ fail" "not deterministic" "$work/base" "$work/wobble" "$work/same"
make "$work/wobble-beta" 1000000 2006000
refuse "two runs of the base that differ in the second case only fail" "beta: two runs" "$work/base" "$work/wobble-beta" "$work/same"
refuse "two runs of the head that differ fail" "not deterministic" "$work/base" "$work/same" "$work/same" "$work/wobble"

mkdir -p "$work/missing" && printf 1000000 > "$work/missing/alpha.ir"
refuse "a head lacking a case fails" "holds cases" "$work/base" "$work/same" "$work/missing"
refuse "a base lacking a case fails" "holds cases" "$work/missing" "$work/same" "$work/same"
cp -r "$work/same" "$work/extra" && printf 5 > "$work/extra/gamma.ir"
refuse "a head with a case no limit names fails" "holds cases" "$work/base" "$work/same" "$work/extra"
mkdir -p "$work/none"
refuse "a directory with no counts fails" "holds cases" "$work/none" "$work/none" "$work/none"

make "$work/zero" 0 2000000
refuse "a count of zero fails" "count of zero" "$work/zero" "$work/zero" "$work/zero"
make "$work/text" abc 2000000
refuse "a count that is not a number fails" "is not a count" "$work/text" "$work/text" "$work/text"

# A figure far from the one expected only warns, since it moves with the
# runner image; the rise over the base is what fails.
make "$work/far" 1500000 2000000
pass "a figure far from the expected one passes" "$work/far" "$work/far" "$work/far"
grep -q 'warning: alpha is' "$work/err" || {
  echo "expected a warning for a figure 50% from the expected one" >&2
  failed=1
}

# The limits file itself.
bad() {
  printf '%b' "$1" > "$work/bad.tsv"
  got=pass
  "$here/compare.sh" "$work/bad.tsv" "$work/base" "$work/same" "$work/same" > "$work/out" 2> "$work/err" || got=fail
  said="$(cat "$work/out" "$work/err")"
  if [ "$got" != fail ] || ! grep -q -- "$2" <<< "$said"; then
    echo "$3: expected a failure saying '$2', got $got: $said" >&2
    failed=1
  fi
}
printf '  # an indented note\n\n# case\talpha\nalpha\t2\t1000000\nbeta\t5\t2000000\n' > "$work/noted.tsv"
if ! "$here/compare.sh" "$work/noted.tsv" "$work/base" "$work/same" "$work/same" > /dev/null 2> "$work/err"; then
  echo "an indented comment and a blank line in the limits are skipped: $(cat "$work/err")" >&2
  failed=1
fi
bad '' 'names no case' "a limits file naming no case"
bad 'alpha\t2\t1000000\nalpha\t2\t1000000\nbeta\t5\t2000000\n' 'twice' "a case named twice"
bad 'alpha\tx\t1000000\nbeta\t5\t2000000\n' 'is not a number' "a limit that is not a number"
bad 'alpha\t2\t0\nbeta\t5\t2000000\n' 'positive integer' "an expected count of zero"
exit "$failed"
