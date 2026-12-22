#!/usr/bin/env bash
# The rules the instruction gate's comparison keeps: written first.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
failed=0

limits="$work/limits.tsv"
printf '# case\tlimit\texpected\nalpha\t2\t1000000\nbeta\t2\t2000000\n' > "$limits"

# make DIR ALPHA BETA
make() {
  mkdir -p "$1"
  printf '%s' "$2" > "$1/alpha.ir"
  printf '%s' "$3" > "$1/beta.ir"
}
# expect pass|fail NAME BASE AGAIN HEAD
expect() {
  local want="$1" name="$2"
  local got=pass
  "$here/compare.sh" "$limits" "$3" "$4" "$5" > "$work/out" 2> "$work/err" || got=fail
  if [ "$got" != "$want" ]; then
    echo "$name: expected $want, got $got" >&2
    cat "$work/out" "$work/err" >&2
    failed=1
  fi
}

make "$work/base" 1000000 2000000
make "$work/same" 1000000 2000000
make "$work/slightly" 1015000 2030000
make "$work/over" 1030000 2000000
make "$work/wobble" 1000800 2000000
make "$work/far" 1500000 2000000

expect pass "a head identical to its base passes" "$work/base" "$work/same" "$work/same"
expect pass "a rise under the limit passes" "$work/base" "$work/same" "$work/slightly"
expect fail "a rise over the limit of one case fails" "$work/base" "$work/same" "$work/over"
expect fail "two runs of the base that differ fail as not deterministic" "$work/base" "$work/wobble" "$work/same"

mkdir -p "$work/missing" && printf 1000000 > "$work/missing/alpha.ir"
expect fail "a head lacking a case fails, not passes" "$work/base" "$work/same" "$work/missing"
expect fail "a base lacking a case fails" "$work/missing" "$work/same" "$work/same"
cp -r "$work/same" "$work/extra" && printf 5 > "$work/extra/gamma.ir"
expect fail "a head with a case no limit names fails" "$work/base" "$work/same" "$work/extra"

make "$work/zero" 0 2000000
expect fail "a count of zero fails" "$work/zero" "$work/zero" "$work/zero"
make "$work/text" abc 2000000
expect fail "a count that is not a number fails" "$work/text" "$work/text" "$work/text"

# A figure far from the one expected only warns, since it moves with the
# runner image; the rise over the base is what fails.
make "$work/far-base" 1500000 2000000
make "$work/far-same" 1500000 2000000
expect pass "a figure far from the expected one passes with a warning" "$work/far-base" "$work/far-same" "$work/far-same"
"$here/compare.sh" "$limits" "$work/far-base" "$work/far-same" "$work/far-same" 2>&1 >/dev/null | grep -q warning || {
  echo "expected a warning for a figure 50% from the expected one" >&2
  failed=1
}

: > "$work/empty.tsv"
if "$here/compare.sh" "$work/empty.tsv" "$work/base" "$work/same" "$work/same" > /dev/null 2>&1; then
  echo "a limits file naming no case must fail" >&2
  failed=1
fi
exit "$failed"
