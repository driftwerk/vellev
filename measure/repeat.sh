#!/bin/bash
# repeat.sh IMAGE : the two cases that ended a little sooner than main's, three times each.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1
docker run -d --name embed --network prove -p 127.0.0.1:58154:8000 -v "$here:/m:ro" python:3-slim python -u /m/embed.py >/dev/null
sleep 5
for case in 8:healthy 20:refusing; do
  IFS=: read -r senders store <<<"$case"
  for time in 1 2 3; do
    db="repeat_${senders}_$time" out="$here/repeat-$senders-$time"
    docker exec pg psql -q -U vellev -c "create database $db" >/dev/null
    docker rm -f node >/dev/null 2>&1; docker volume rm data >/dev/null 2>&1; docker volume create data >/dev/null
    docker run --rm -u 0 -v data:/data -v models:/models --entrypoint chown "$image" 10001:10001 /data /models
    docker run -d --name node --network prove --memory=2g --memory-swap=2g --cpus=3 \
      -p 127.0.0.1:58152:8080 -p 127.0.0.1:58153:9464 -v data:/data -v models:/var/lib/vellev/models \
      -e VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/$db -e VELLEV_STORE=file:///data/store \
      -e VELLEV_CACHE_DIR=/data/cache -e VELLEV_API_KEYS=dev-key -e VELLEV_MEMORY_MB=512 \
      -e VELLEV_EMBEDDING_URLS=http://embed:8000 -e VELLEV_METRICS_LISTEN=0.0.0.0:9464 "$image" >/dev/null
    for _ in $(seq 600); do curl -sf http://127.0.0.1:58152/health/ready >/dev/null && break; sleep 0.5; done
    SENDERS=$senders OUTAGE=90 timeout 600 python3 -u "$here/outage.py" http://127.0.0.1:58152 http://127.0.0.1:58153 http://127.0.0.1:58154 node made "$image" "$store" 2>&1 | tee "$out.out"
    docker logs node > "$out.node.log" 2>&1
  done
done
summary=$(grep -h "^SWEEP\|^OUTAGE\|^NODE\|^ROWS\|^after counting" "$here"/repeat-*.out)
[ -z "${GITHUB_STEP_SUMMARY:-}" ] || printf '```\n%s\n```\n' "$summary" >> "$GITHUB_STEP_SUMMARY"
