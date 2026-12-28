#!/bin/bash
# diag.sh IMAGE NAME SECONDS
# The steady load against one node in 2 GiB and 3 CPUs, then every acknowledged
# row is checked: on the running node, or, if the node died, on a node started
# again on the same data (2 GiB first; 8 GiB only if 2 GiB cannot do the check).
# NODE_ENV: one more setting for the node. KILL_AT: kill the node that many
# seconds into the load (read by load.py: the harness's own test of the restart path).
# Exit: 0 every acknowledged row is there; 3 it is not; 1 nothing could be told.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1 name=$2 seconds=$3
out="$here/out"
mkdir -p "$out"
db="run_$(date +%s%N)"
api=http://127.0.0.1:58152 metrics=http://127.0.0.1:58153
docker exec pg psql -q -U vellev -c "create database $db" >/dev/null
docker rm -f node >/dev/null 2>&1; docker volume rm data >/dev/null 2>&1
docker volume create data >/dev/null
docker run --rm -u 0 -v data:/data -v models:/models --entrypoint chown "$image" 10001:10001 /data /models
node() { # node MEMORY
  docker run -d --name node --network prove --memory="$1" --memory-swap="$1" --cpus=3 \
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
node 2g || { say "RESULT $name NO RUN: the node did not start"; exit 1; }
timeout $((seconds + 900)) python3 -I -u "$here/load.py" steady $api $metrics "$seconds" node "$out/$name.json" 2>&1 | tee "$out/$name.load"
loaded=${PIPESTATUS[0]}
under=$(state)
docker logs node > "$out/$name.node.log" 2>&1
grep -h -E '<jemalloc>.*(dirty_decay_ms|muzzy_decay_ms|background_thread)' "$out/$name.node.log" | while read -r line; do say "SETTING $name $line"; done
[ -f "$out/$name.json" ] || { say "RESULT $name NO RUN: the load wrote nothing (rc=$loaded, $under)"; exit 1; }
took=$(python3 -I -c 'import json,sys; print(int(json.load(open(sys.argv[1]))["took"]))' "$out/$name.sum.json")
say "LOAD $name load_rc=$loaded took=${took}s of $seconds node: $under"

check() { # check LABEL: every acknowledged row, on the node that runs now
  timeout 3000 python3 -I -u "$here/load.py" verify $api x 0 node "$out/$name.json" 2>&1 | tee "$out/$name.$1"
  local rc=${PIPESTATUS[0]}
  grep -h '^t[0-9]\|^emb:\|^VERIFY' "$out/$name.$1" | while read -r line; do say "ROWS $name $1 $line"; done
  grep -q '^VERIFY OK' "$out/$name.$1" && return 0
  grep -q '^VERIFY FAILED' "$out/$name.$1" && return 3
  return 1
}

if [ "$under" = "$up" ]; then
  check live; rows=$?
  where="the running node"
  docker logs node > "$out/$name.node.log" 2>&1
  after=$(state)
  [ "$after" = "$up" ] || say "NOTE $name the node died while its rows were read: $after"
fi
if [ "$under" != "$up" ] || [ "${rows:-1}" = 1 ]; then
  rows=1
  for memory in 2g 8g; do
    docker rm -f node >/dev/null
    sleep 35
    if node $memory; then
      say "RESTART $name at $memory ready: $(state)"
      check restart-$memory; rows=$?
      say "RESTART $name at $memory after reading: $(state)"
    else
      say "RESTART $name at $memory did not become ready: $(state)"
    fi
    docker logs node > "$out/$name.restart-$memory.node.log" 2>&1
    where="a node restarted at $memory"
    [ $rows = 1 ] || break
  done
fi
docker rm -f node >/dev/null
case $rows in 0) told="every acknowledged row is there" ;; 3) told="ROWS MISSING OR WRONG" ;; *) told="rows NOT CHECKED" ;; esac
say "RESULT $name after_load: $under took=${took}s ; $told, checked on $where"
exit $rows
