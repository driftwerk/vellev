#!/bin/bash
# run.sh IMAGE MODE SECONDS NAME : one node in 2 GiB, a fresh database and store; then a
# restart and every acknowledged row looked for.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1 mode=$2 seconds=$3 name=$4
db="run_$(date +%s)"
docker exec pg psql -q -U vellev -c "create database $db" >/dev/null
docker rm -f node >/dev/null 2>&1; docker volume rm data >/dev/null 2>&1
docker volume create data >/dev/null
docker run --rm -u 0 -v data:/data -v models:/models --entrypoint chown "$image" 10001:10001 /data /models
node() {
  docker run -d --name node --network prove --memory=${MEM:-2g} --memory-swap=${MEM:-2g} --cpus=3 \
    -p 127.0.0.1:58152:8080 -p 127.0.0.1:58153:9464 \
    -v data:/data -v models:/var/lib/vellev/models \
    -e VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/$db -e VELLEV_STORE=file:///data/store \
    -e VELLEV_CACHE_DIR=/data/cache -e VELLEV_API_KEYS=dev-key -e VELLEV_MEMORY_MB=512 \
    -e VELLEV_METRICS_LISTEN=0.0.0.0:9464 ${UNFLUSHED:+-e VELLEV_UNFLUSHED_MB=$UNFLUSHED} "$image" >/dev/null
  for _ in $(seq 600); do
    curl -sf http://127.0.0.1:58152/health/ready >/dev/null && return 0
    sleep 0.5
  done
  docker logs --tail 40 node; return 1
}
node || exit 1
timeout $((seconds + 900 + ${QUIET:-0})) python3 -u "$here/load.py" "$mode" http://127.0.0.1:58152 http://127.0.0.1:58153 "$seconds" node "$here/$name.json" 2>&1 | tee "$here/$name.load"
loaded=${PIPESTATUS[0]}
took=$(sed -n 's/^mode [a-z]* took \([0-9]*\)s.*/\1/p' "$here/$name.load")
state=$(docker inspect -f 'oomkilled={{.State.OOMKilled}} running={{.State.Running}}' node)
docker logs node > "$here/$name.node.log" 2>&1
docker rm -f node >/dev/null
# The dead or removed node's leases run out.
sleep 35
node || exit 1
timeout 3000 python3 -u "$here/load.py" verify http://127.0.0.1:58152 x 0 node "$here/$name.json" 2>&1 | tee "$here/$name.verified"
verified=${PIPESTATUS[0]}
after=$(docker inspect -f 'oomkilled={{.State.OOMKilled}} running={{.State.Running}}' node)
docker logs node > "$here/$name.verify.log" 2>&1
docker rm -f node >/dev/null
result="RESULT $name load_rc=$loaded took=${took:-none}s under_load: $state ; verify_rc=$verified while_verified: $after"
figures=$(grep -h "^after \|^mode \|: acked \|CONTAINER STOPPED\|^VERIFY" "$here/$name.load" "$here/$name.verified")
printf '%s\n%s\n' "$result" "$figures"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then printf '```\n%s\n%s\n```\n' "$result" "$figures" >> "$GITHUB_STEP_SUMMARY"; fi
# A burst that ended before its time proves nothing.
if [ "$mode" = burst ] && [ "${took:-0}" -lt "$seconds" ]; then echo "$name lasted ${took:-0}s of $seconds"; exit 1; fi
[ $loaded = 0 ] && [ "$state" = "oomkilled=false running=true" ] && [ $verified = 0 ] && [ "$after" = "oomkilled=false running=true" ]
