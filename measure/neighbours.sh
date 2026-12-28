#!/bin/bash
# The node's network, model volume, Postgres and the proxy, and the built
# images loaded. MinIO is started afresh by each run.
set -euo pipefail
here=$(dirname "$(readlink -f "$0")")
for f in images/*.tar.gz; do docker load -q -i "$f"; done
rm -rf images
docker network create prove
docker volume create models
docker run -d --name pg --network prove -e POSTGRES_USER=vellev -e POSTGRES_PASSWORD=vellev -e POSTGRES_DB=vellev postgres:17
docker run -d --name proxy --network prove -p 127.0.0.1:59001:9001 -p 127.0.0.1:59002:9000 \
  -v "$here:/measure:ro" python:3.13-slim python3 -I /measure/proxy.py 9000 9001 minio:9000
docker pull -q quay.io/minio/minio:RELEASE.2025-09-07T16-13-09Z
docker image inspect -f 'MinIO image: {{index .RepoDigests 0}}' quay.io/minio/minio:RELEASE.2025-09-07T16-13-09Z
sleep 10
until docker exec pg pg_isready -h 127.0.0.1 -U vellev; do sleep 1; done
curl -sf --retry 20 --retry-all-errors --retry-delay 1 http://127.0.0.1:59001/stats >/dev/null
