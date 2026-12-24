#!/bin/bash
# times.sh : main and the branch in turn, five times each, on one machine.
set -u
here=$(dirname "$(readlink -f "$0")")
. "$here/node.sh"
embedder
for round in 1 2 3 4 5; do
  # The order swapped every round, so that neither is always first.
  [ $((round % 2)) = 1 ] && order="main branch" || order="branch main"
  for label in $order; do
    node "vellev:$label" "times_${label}_$round" || exit 1
    timeout 600 python3 -I -u "$here/times.py" $label $round 2>&1 | tee -a "$here/times.out" || exit 1
  done
done
