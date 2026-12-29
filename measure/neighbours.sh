#!/bin/bash
# The node's network, model volume, Postgres and the proxy, and the built
# images loaded. MinIO is started afresh by each run.
set -euo pipefail
here=$(dirname "$(readlink -f "$0")")
for f in images/*.tar.gz; do docker load -q -i "$f"; done
rm -rf images
docker network create prove
docker volume create models
docker run -d --name pg --network prove -e POSTGRES_USER=vellev -e POSTGRES_PASSWORD=vellev -e POSTGRES_DB=vellev postgres:17@sha256:00bac32e99d4924150fa2a55aa5ae7ef0cea493b04f9484af55219ca20152a57
docker run -d --name proxy --network prove -p 127.0.0.1:59001:9001 -p 127.0.0.1:59002:9000 \
  -v "$here:/measure:ro" python:3.13-slim@sha256:8ecf205d1da0963036b80808e1d91b2a92c6eb305ecf9e663b5b4934e33d0f1f \
  python3 -I /measure/proxy.py 9000 9001 minio:9000
# Built by the workflow from source, and loaded above (DESIGN.md).
docker run --rm vellev-minio:built --version
sleep 10
until docker exec pg pg_isready -h 127.0.0.1 -U vellev; do sleep 1; done
curl -sf --retry 20 --retry-all-errors --retry-delay 1 http://127.0.0.1:59001/stats >/dev/null
