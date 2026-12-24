#!/bin/bash
# outage.sh IMAGE : every flush refused while twenty tenants write; each kind twice.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1 rc=0
docker run -d --name embed --network prove -p 127.0.0.1:58154:8000 -v "$here:/m:ro" python:3-slim python -u /m/embed.py >/dev/null
sleep 5
for kind in made supplied; do
  for store in refusing healthy; do
    db="outage_${kind}_$store"
    docker exec pg psql -q -U vellev -c "create database $db" >/dev/null
    docker rm -f node >/dev/null 2>&1; docker volume rm data >/dev/null 2>&1; docker volume create data >/dev/null
    docker run --rm -u 0 -v data:/data -v models:/models --entrypoint chown "$image" 10001:10001 /data /models
    docker run -d --name node --network prove --memory=2g --memory-swap=2g --cpus=3 \
      -p 127.0.0.1:58152:8080 -p 127.0.0.1:58153:9464 -v data:/data -v models:/var/lib/vellev/models \
      -e VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/$db -e VELLEV_STORE=file:///data/store \
      -e VELLEV_CACHE_DIR=/data/cache -e VELLEV_API_KEYS=dev-key -e VELLEV_MEMORY_MB=512 \
      -e VELLEV_EMBEDDING_URLS=http://embed:8000 -e VELLEV_METRICS_LISTEN=0.0.0.0:9464 "$image" >/dev/null
    for _ in $(seq 600); do curl -sf http://127.0.0.1:58152/health/ready >/dev/null && break; sleep 0.5; done
    timeout 900 python3 -u "$here/outage.py" http://127.0.0.1:58152 http://127.0.0.1:58153 http://127.0.0.1:58154 node "$kind" "$image" "$store" 2>&1 | tee "$here/outage-$kind-$store.out"
    [ "${PIPESTATUS[0]}" = 0 ] || rc=1
    docker inspect -f "case $kind/$store oomkilled={{.State.OOMKilled}} running={{.State.Running}}" node
    docker logs node > "$here/outage-$kind-$store.node.log" 2>&1
  done
done
summary=$(grep -h "^OUTAGE\|^outage:\|^first\|^segment\|^NODE\|^sample" "$here"/outage-*.out)
[ -z "${GITHUB_STEP_SUMMARY:-}" ] || printf '```\n%s\n```\n' "$summary" >> "$GITHUB_STEP_SUMMARY"
exit $rc
