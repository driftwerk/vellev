#!/bin/bash
# merge.sh IMAGE : the burst in 2 GiB, then the same data in 6 GiB, where there is room to merge.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1
db="run_$(date +%s)"
docker exec pg psql -q -U vellev -c "create database $db" >/dev/null
docker volume create data >/dev/null
docker run --rm -u 0 -v data:/data -v models:/models --entrypoint chown "$image" 10001:10001 /data /models
node() {
  size=$1; shift
  docker run -d --name node --network prove --memory=$size --memory-swap=$size --cpus=3 \
    -p 127.0.0.1:58152:8080 -p 127.0.0.1:58153:9464 \
    -v data:/data -v models:/var/lib/vellev/models \
    -e VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/$db -e VELLEV_STORE=file:///data/store \
    -e VELLEV_CACHE_DIR=/data/cache -e VELLEV_API_KEYS=dev-key -e VELLEV_MEMORY_MB=512 \
    -e VELLEV_METRICS_LISTEN=0.0.0.0:9464 "$@" "$image" >/dev/null
  for _ in $(seq 600); do
    curl -sf http://127.0.0.1:58152/health/ready >/dev/null && return 0
    sleep 0.5
  done
  docker logs --tail 40 node; return 1
}
node 2g || exit 1
timeout 1200 python3 -u "$here/load.py" burst http://127.0.0.1:58152 http://127.0.0.1:58153 300 node "$here/burst.json" 2>&1 | tee "$here/burst.load"
docker logs node > "$here/burst.node.log" 2>&1
docker rm -f node >/dev/null
# The removed node's leases run out.
sleep 35
node 6g -e VELLEV_RESTORE_WINDOW_SECS=1 || exit 1
timeout 1800 python3 -u "$here/merge.py" http://127.0.0.1:58152 http://127.0.0.1:58153 node 2>&1 | tee "$here/merge.out"
status=${PIPESTATUS[0]}
docker logs node > "$here/merge.node.log" 2>&1
docker inspect -f 'MERGE node oomkilled={{.State.OOMKilled}} running={{.State.Running}}' node | tee -a "$here/merge.out"
docker rm -f node >/dev/null
[ -n "${GITHUB_STEP_SUMMARY:-}" ] && { echo '```'; grep -h "^MERGE\|^mode " "$here/burst.load" "$here/merge.out"; echo '```'; } >> "$GITHUB_STEP_SUMMARY"
exit $status
