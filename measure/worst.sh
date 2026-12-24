#!/bin/bash
# worst.sh IMAGE : the node in 2 GiB afresh for each case, twice each.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1 rc=0
docker run -d --name embed --network prove -p 127.0.0.1:58154:8000 -v "$here:/m:ro" python:3-slim python -u /m/embed.py >/dev/null
sleep 5
for chunks in 0 6 12; do
  for time in 1 2; do
    db="worst_${chunks}_$time"
    docker exec pg psql -q -U vellev -c "create database $db" >/dev/null
    docker rm -f node >/dev/null 2>&1; docker volume rm data >/dev/null 2>&1; docker volume create data >/dev/null
    docker run --rm -u 0 -v data:/data -v models:/models --entrypoint chown "$image" 10001:10001 /data /models
    docker run -d --name node --network prove --memory=2g --memory-swap=2g --cpus=3 \
      -p 127.0.0.1:58152:8080 -p 127.0.0.1:58153:9464 -v data:/data -v models:/var/lib/vellev/models \
      -e VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/$db -e VELLEV_STORE=file:///data/store \
      -e VELLEV_CACHE_DIR=/data/cache -e VELLEV_API_KEYS=dev-key -e VELLEV_MEMORY_MB=512 \
      -e VELLEV_EMBEDDING_URLS=http://embed:8000 -e VELLEV_METRICS_LISTEN=0.0.0.0:9464 "$image" >/dev/null
    for _ in $(seq 600); do curl -sf http://127.0.0.1:58152/health/ready >/dev/null && break; sleep 0.5; done
    timeout 1800 python3 -u "$here/worst.py" http://127.0.0.1:58152 http://127.0.0.1:58153 http://127.0.0.1:58154 node "$chunks" 2>&1 | tee "$here/worst-$chunks-$time.out"
    [ "${PIPESTATUS[0]}" = 0 ] || rc=1
    docker inspect -f "case $chunks/$time oomkilled={{.State.OOMKilled}} running={{.State.Running}}" node
    docker logs node > "$here/worst-$chunks-$time.node.log" 2>&1
  done
done
summary=$(grep -h "^WORST\|^at release\|^fill writes\|^large write" "$here"/worst-*.out)
[ -z "${GITHUB_STEP_SUMMARY:-}" ] || printf '```\n%s\n```\n' "$summary" >> "$GITHUB_STEP_SUMMARY"
exit $rc
