#!/bin/bash
# one.sh IMAGE : one sender of the largest write, with every sample of what holds the memory.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1
docker rm -f embed >/dev/null 2>&1
docker run -d --name embed --network prove -p 127.0.0.1:58154:8000 -v "$here:/m:ro" python:3-slim python -u /m/embed.py >/dev/null
sleep 5
void=0
for kind in ${KIND:-made}; do
  db="one_${kind}_${BODY_MIB:-32}${PRECHECK:+_pre}" out="$here/one-$kind-${BODY_MIB:-32}${PRECHECK:+-pre}"
  docker exec pg psql -q -U vellev -c "create database $db" >/dev/null
  docker rm -f node >/dev/null 2>&1; docker volume rm data >/dev/null 2>&1; docker volume create data >/dev/null
  docker run --rm -u 0 -v data:/data -v models:/models --entrypoint chown "$image" 10001:10001 /data /models
  docker run --rm -u 0 -v data:/data --entrypoint sh "$image" -c "mkdir -p /data/prof /data/first && chown 10001:10001 /data/prof"
  node() { docker "$@" --name node --network prove --memory=${NODE_GB:-2}g --memory-swap=${NODE_GB:-2}g --cpus=3 ${MERGE_BYTES:+-e VELLEV_MERGE_BUILD_BYTES=$MERGE_BYTES} ${FLUSH_ROWS:+-e VELLEV_FLUSH_ROWS=$FLUSH_ROWS} ${TENANT_PCT:+-e VELLEV_TENANT_MEMORY_PERCENT=$TENANT_PCT} ${UNFLUSHED_MB:+-e VELLEV_UNFLUSHED_MB=$UNFLUSHED_MB} \
    -p 127.0.0.1:58152:8080 -p 127.0.0.1:58153:9464 -v data:/data -v models:/var/lib/vellev/models \
    -e _RJEM_MALLOC_CONF="$MALLOC" -e VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/$db -e VELLEV_STORE=file:///data/store \
    -e VELLEV_CACHE_DIR=/data/cache -e VELLEV_API_KEYS=dev-key -e VELLEV_MEMORY_MB=512 \
    -e VELLEV_EMBEDDING_URLS=http://embed:8000 -e VELLEV_METRICS_LISTEN=0.0.0.0:9464 "$image" >/dev/null; }
  # The harness makes the node afresh with these to hand freed pages back at once.
  export -f node; export db image MALLOC="${MALLOC_SET:-}"
  node run -d
  for _ in $(seq 600); do curl -sf http://127.0.0.1:58152/health/ready >/dev/null && break; sleep 0.5; done
  SENDERS=${SENDERS:-1} OUTAGE=${OUTAGE:-150} timeout ${LIMIT:-1200} python3 -u "$here/outage.py" http://127.0.0.1:58152 http://127.0.0.1:58153 http://127.0.0.1:58154 node "$kind" "$image" healthy > "$out.out" 2>&1 || { echo "one.sh: the $kind case failed or cannot be used"; void=1; }
  if [ -n "${LADDER_MIB:-}" ] && ! grep -q "^LADDER [0-9]" "$out.out"; then echo "one.sh: the ladder was not measured"; void=1; fi
  grep -v "^ROW" "$out.out"
  docker logs node > "$out.node.log" 2>&1
done
summary=$(grep -h "^LADDER\|^STATE \|^STEADY \|^GATE\|^PRECHECK\|^DATA \|^WRITE \|^PUBLISH \|^FILL backlog\|^FILL held\|^SET \|^COPY \|^FIRST \|^FILL label\|^WAYOUT \|^TOOK \|^LOOPING\|^ARM \|^SWEEP\|^OUTAGE\|^NODE\|^ROWS\|^after counting" "$here"/one-*.out)
[ -z "${GITHUB_STEP_SUMMARY:-}" ] || printf '```\n%s\n```\n' "$summary" >> "$GITHUB_STEP_SUMMARY"
exit $void
