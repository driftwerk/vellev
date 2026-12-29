#!/bin/bash
# run.sh IMAGE BUILD ARM THROTTLE_SECONDS LINE_PERCENT NAME
# One node in 2 GiB and 3 CPUs on a fresh database and MinIO bucket, behind the
# proxy. The load runs, its log puts are refused for a while, and every
# acknowledged row is then checked: on the running node, or, if the node died,
# on one started again on the same data (2 GiB first; 8 GiB only if 2 GiB
# cannot do the check). What happened goes to out/NAME.run.json; judge.py
# gives the verdict. SECONDS_OF_LOAD, THROTTLE_AT and KILL_AT are for check.sh.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1 build=$2 arm=$3 throttle=$4 line=$5 name=$6
seconds=${SECONDS_OF_LOAD:-150} at=${THROTTLE_AT:-60}
out="$here/out"
mkdir -p "$out"
. "$here/node.sh"
record() { python3 -I "$here/judge.py" record "$out/$name.run.json" "$@"; }
record build="$build" arm="$arm" throttle="$throttle" line="$line" rows=unchecked

final() { docker inspect -f 'exit={{.State.ExitCode}} oomkilled={{.State.OOMKilled}} running={{.State.Running}}' node 2>/dev/null || echo gone; }
# remove LABEL : how the node ended goes on record, then it is removed. A node
# that is stopping is waited for; one still running after 30 s is recorded so.
remove() {
  timeout 30 docker wait node >/dev/null 2>&1
  record end_$1="$(final)"
  docker rm -f node >/dev/null
}

fresh "$image" || { echo "$name NO RUN: no store"; exit 1; }
node "$image" 2g "$line" || {
  docker logs node > "$out/$name.node.log" 2>&1
  remove start
  echo "$name NO RUN: the node did not start"
  exit 1
}
timeout $((seconds + 600)) python3 -I -u "$here/load.py" throttle $api $metrics "$seconds" node \
  "$out/$name.json" $control "$throttle" "$at" 2>&1 | tee "$out/$name.load"
record load_rc="${PIPESTATUS[0]}" after_load="$(state)"
curl -sf $control/stats > "$out/$name.proxy.json"
docker logs node > "$out/$name.node.log" 2>&1
[ -f "$out/$name.json" ] || { remove load; echo "$name NO RUN: the load wrote nothing"; exit 1; }

check() { # check LABEL : every acknowledged row, on the node that runs now
  timeout 900 python3 -I -u "$here/load.py" verify $api x 0 node "$out/$name.json" 2>&1 | tee "$out/$name.$1" | grep -v '^t[0-9]*: .* missing 0 wrong 0 refused_yet_held 0 never_sent_yet_held 0 '
  grep -q '^VERIFY OK' "$out/$name.$1" && return 0
  grep -q '^VERIFY FAILED' "$out/$name.$1" && return 3
  return 1
}

rows=1
if [ "$(state)" = "$up" ]; then
  check live; rows=$?
  docker logs node > "$out/$name.node.log" 2>&1
fi
record after_check="$(state)"
# Dead at any point, or the check could not be done: started again.
if [ "$(state)" != "$up" ] || [ $rows = 1 ]; then
  rows=1
  for memory in 2g 8g; do
    remove before_$memory
    sleep 35
    if node "$image" $memory "$line"; then
      check restart-$memory; rows=$?
    fi
    record restart_$memory="$(state)"
    docker logs node > "$out/$name.restart-$memory.node.log" 2>&1
    [ $rows = 1 ] || break
  done
fi
case $rows in 0) record rows=ok ;; 3) record rows=bad ;; esac
# Again, so that a 502 during the row check or a restart is counted too.
curl -sf $control/stats > "$out/$name.proxy.json"
remove final
cat "$out/$name.run.json"
echo
