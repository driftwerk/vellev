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
  docker run -d --name node --network prove --memory=2g --memory-swap=2g --cpus=3 \
    -p 127.0.0.1:58152:8080 -p 127.0.0.1:58153:9464 \
    -v data:/data -v models:/var/lib/vellev/models \
    -e VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/$db -e VELLEV_STORE=file:///data/store \
    -e VELLEV_CACHE_DIR=/data/cache -e VELLEV_API_KEYS=dev-key -e VELLEV_MEMORY_MB=512 \
    -e VELLEV_METRICS_LISTEN=0.0.0.0:9464 "$image" >/dev/null
  for _ in $(seq 600); do
    curl -sf http://127.0.0.1:58152/health/ready >/dev/null && return 0
    sleep 0.5
  done
  docker logs --tail 40 node; return 1
}
node || exit 1
timeout $((seconds + 900)) python3 "$here/load.py" "$mode" http://127.0.0.1:58152 http://127.0.0.1:58153 "$seconds" node "$here/$name.json"
loaded=$?
state=$(docker inspect -f 'oomkilled={{.State.OOMKilled}} running={{.State.Running}}' node)
docker logs node > "$here/$name.node.log" 2>&1
docker rm -f node >/dev/null
# The dead or removed node's leases run out.
sleep 35
node || exit 1
timeout 3000 python3 "$here/load.py" verify http://127.0.0.1:58152 x 0 node "$here/$name.json"
verified=$?
after=$(docker inspect -f 'oomkilled={{.State.OOMKilled}} running={{.State.Running}}' node)
docker logs node > "$here/$name.verify.log" 2>&1
docker rm -f node >/dev/null
echo "RESULT $name load_rc=$loaded under_load: $state ; verify_rc=$verified while_verified: $after"
[ $loaded = 0 ] && [ "$state" = "oomkilled=false running=true" ] && [ $verified = 0 ] && [ "$after" = "oomkilled=false running=true" ]
