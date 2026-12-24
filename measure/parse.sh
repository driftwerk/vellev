#!/bin/bash
# parse.sh IMAGE : each kind of large body, refused after parsing (no such collection) and taken.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1
. "$here/node.sh"
embedder
n=0 failed=0
for kind in supplied made longtext deletes; do
  for where in nope docs; do
    n=$((n+1))
    node "$image" parse$n || exit 1
    timeout 700 python3 -I -u "$here/parse.py" $kind $where 2>&1 | tee -a "$here/parse.out"
    [ "${PIPESTATUS[0]}" = 0 ] || failed=1
  done
done
[ -z "${GITHUB_STEP_SUMMARY:-}" ] || printf '```\n%s\n```\n' "$(cat "$here/parse.out")" >> "$GITHUB_STEP_SUMMARY"
exit $failed
