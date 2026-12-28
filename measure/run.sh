#!/bin/bash
# run.sh IMAGE MODE SECONDS NAME KIND
# One node in 2 GiB and 3 CPUs with production's settings, a fresh database and
# store. KIND:
#   proof    load, then every row checked on the running node; then the node is
#            killed and started again, and that is reported apart.
#   control  the old build: it has to be killed for memory, or the run proves nothing.
#   load     load and the check on the running node only (the speed runs).
# Exit: 0 as wanted; 1 failed; 2 the load and rows were fine but the restart was not.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1 mode=$2 seconds=$3 name=$4 kind=$5
out="$here/out"
mkdir -p "$out"
db="run_$(date +%s%N)"
api=http://127.0.0.1:58152 metrics=http://127.0.0.1:58153
docker exec pg psql -q -U vellev -c "create database $db" >/dev/null
docker rm -f node >/dev/null 2>&1; docker volume rm data >/dev/null 2>&1
docker volume create data >/dev/null
docker run --rm -u 0 -v data:/data -v models:/models --entrypoint chown "$image" 10001:10001 /data /models
node() {
  docker run -d --name node --network prove --memory=2g --memory-swap=2g --cpus=3 \
    -p 127.0.0.1:58152:8080 -p 127.0.0.1:58153:9464 \
    -v data:/data -v models:/var/lib/vellev/models \
    -e VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/$db -e VELLEV_STORE=file:///data/store \
    -e VELLEV_CACHE_DIR=/data/cache -e VELLEV_API_KEYS=dev-key -e VELLEV_MEMORY_MB=512 \
    ${NODE_ENV:+-e $NODE_ENV} -e VELLEV_METRICS_LISTEN=0.0.0.0:9464 "$image" >/dev/null
  for _ in $(seq 600); do
    curl -sf $api/health/ready >/dev/null && return 0
    [ "$(docker inspect -f '{{.State.Running}}' node)" = true ] || break
    sleep 0.5
  done
  docker logs --tail 40 node; return 1
}
state() { docker inspect -f 'oomkilled={{.State.OOMKilled}} running={{.State.Running}}' node 2>/dev/null || echo gone; }
say() {
  echo "$*"
  [ -z "${GITHUB_STEP_SUMMARY:-}" ] || echo "    $*" >> "$GITHUB_STEP_SUMMARY"
}
up="oomkilled=false running=true"
node || { say "RESULT $name NO RUN: the node did not start"; exit 1; }
timeout $((seconds + 900)) python3 -I -u "$here/load.py" "$mode" $api $metrics "$seconds" node "$out/$name.json" 2>&1 | tee "$out/$name.load"
loaded=${PIPESTATUS[0]}
under=$(state)
docker logs node > "$out/$name.node.log" 2>&1
took=$(python3 -I -c 'import json,sys; print(int(json.load(open(sys.argv[1]))["took"]))' "$out/$name.sum.json" 2>/dev/null || echo 0)
say "LOAD $name load_rc=$loaded took=${took}s node_after_load: $under"
say "$(grep -h '^SUMMARY' "$out/$name.load")"

if [ "$kind" = control ]; then
  docker rm -f node >/dev/null
  if [ "${under%% *}" = oomkilled=true ]; then
    say "RESULT $name CONTROL HOLDS: the old build was killed for memory after ${took}s"; exit 0
  fi
  say "RESULT $name THE RUN PROVES NOTHING: the old build was not killed for memory ($under)"; exit 1
fi

live=none
if [ "$under" = "$up" ]; then
  timeout 3000 python3 -I -u "$here/load.py" verify $api x 0 node "$out/$name.json" 2>&1 | tee "$out/$name.live"
  live=${PIPESTATUS[0]}
  grep -h '^t[0-9]\|^emb:\|^VERIFY' "$out/$name.live" | while read -r line; do say "LIVE $name $line"; done
fi
checked=$(state)
docker logs node > "$out/$name.node.log" 2>&1
short=0
# A burst that ended before its time proves nothing.
[ "$mode" = burst ] && [ "$took" -lt "$seconds" ] && short=1
main=FAIL
[ "$loaded" = 0 ] && [ $short = 0 ] && [ "$under" = "$up" ] && [ "$live" = 0 ] && [ "$checked" = "$up" ] && main=PASS
say "RESULT $name $main: load_rc=$loaded took=${took}s of $seconds node_after_load: $under ; live_check_rc=$live node_after_check: $checked"

if [ "$kind" != proof ]; then
  docker rm -f node >/dev/null
  [ $main = PASS ]; exit
fi

# The restart, reported apart: a kill, the leases left to run out, a start.
docker rm -f node >/dev/null
sleep 35
began=$(date +%s)
started=yes
node || started=no
say "RESTART $name ready=$started after $(($(date +%s) - began))s node: $(state)"
read_rc=none
writes=""
if [ $started = yes ]; then
  timeout 3000 python3 -I -u "$here/load.py" verify $api x 0 node "$out/$name.json" 2>&1 | tee "$out/$name.restart"
  read_rc=${PIPESTATUS[0]}
  grep -h '^t[0-9]\|^emb:\|^VERIFY' "$out/$name.restart" | while read -r line; do say "RESTART $name $line"; done
  say "RESTART $name after reading: $(state)"
  # A write opens the tenant for writing. A delete is never refused for the share.
  for t in 1 2 3; do
    got=000
    for _ in $(seq 60); do
      got=$(curl -s -o "$out/$name.write-t$t" -w '%{http_code}' -m 300 -X POST $api/v1/tenants/t$t/changes \
        -H 'authorization: Bearer dev-key' -H 'content-type: application/json' \
        -d '{"changes":[{"op":"delete","collection":"docs","id":"ffffffff-0000-4000-8000-000000000000"}]}')
      [ "$got" = 503 ] || [ "$got" = 429 ] || break
      sleep 5
    done
    writes="$writes t$t=$got"
  done
fi
after=$(state)
docker logs node > "$out/$name.restart.node.log" 2>&1
docker rm -f node >/dev/null
restart=FINDING
[ $started = yes ] && [ "$read_rc" = 0 ] && [ "$writes" = " t1=200 t2=200 t3=200" ] && [ "$after" = "$up" ] && restart=OK
say "RESTART $name $restart: read_check_rc=$read_rc writes:$writes node: $after"
[ $main = PASS ] || exit 1
[ $restart = OK ] || exit 2
