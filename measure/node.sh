# Sourced by run.sh and check.sh: a fresh store and database, and the node.
api=http://127.0.0.1:58152 metrics=http://127.0.0.1:58153
control=http://127.0.0.1:59001
up="oomkilled=false running=true"

fresh() { # IMAGE : sets db, the database and bucket of this run
  db="run-$(date +%s%N)"
  docker rm -f node minio >/dev/null 2>&1 || true
  docker volume rm data store >/dev/null 2>&1 || true
  docker volume create data >/dev/null
  docker volume create store >/dev/null
  docker run -d --name minio --network prove -p 127.0.0.1:59000:9000 -v store:/data \
    -e MINIO_ROOT_USER=vellevkey -e MINIO_ROOT_PASSWORD=vellevsecret \
    quay.io/minio/minio:RELEASE.2025-09-07T16-13-09Z server /data >/dev/null
  curl -sf --retry 60 --retry-all-errors --retry-delay 1 http://127.0.0.1:59000/minio/health/ready >/dev/null
  python3 -I "$here/s3sig.py" mkbucket 127.0.0.1:59000 "$db"
  docker exec pg psql -q -U vellev -c "create database \"$db\"" >/dev/null
  curl -sf -X POST $control/reset >/dev/null
  docker run --rm -u 0 -v data:/data -v models:/models --entrypoint chown "$1" 10001:10001 /data /models
}

node() { # IMAGE MEMORY [LINE_PERCENT]
  docker run -d --name node --network prove --memory="$2" --memory-swap="$2" --cpus=3 \
    -p 127.0.0.1:58152:8080 -p 127.0.0.1:58153:9464 \
    -v data:/data -v models:/var/lib/vellev/models \
    -e VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/$db -e VELLEV_STORE=s3://$db \
    -e AWS_ENDPOINT=http://proxy:9000 -e AWS_ALLOW_HTTP=true -e AWS_REGION=us-east-1 \
    -e AWS_ACCESS_KEY_ID=vellevkey -e AWS_SECRET_ACCESS_KEY=vellevsecret \
    -e VELLEV_CACHE_DIR=/data/cache -e VELLEV_API_KEYS=dev-key -e VELLEV_MEMORY_MB=512 \
    -e VELLEV_MEMORY_HARD_LINE_PERCENT="${3:-85}" \
    -e VELLEV_METRICS_LISTEN=0.0.0.0:9464 "$1" >/dev/null || return 1
  for _ in $(seq 600); do
    curl -sf $api/health/ready >/dev/null && return 0
    [ "$(docker inspect -f '{{.State.Running}}' node)" = true ] || break
    sleep 0.5
  done
  docker logs --tail 40 node; return 1
}

state() { docker inspect -f 'oomkilled={{.State.OOMKilled}} running={{.State.Running}}' node 2>/dev/null || echo gone; }
