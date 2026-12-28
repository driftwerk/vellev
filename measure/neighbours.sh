#!/bin/bash
# The node's network, model volume and Postgres, and the built images loaded.
set -euo pipefail
for f in images/*.tar.gz; do docker load -q -i "$f"; done
rm -rf images
docker network create prove
docker volume create models
docker run -d --name pg --network prove -e POSTGRES_USER=vellev -e POSTGRES_PASSWORD=vellev -e POSTGRES_DB=vellev postgres:17
sleep 10
until docker exec pg pg_isready -h 127.0.0.1 -U vellev; do sleep 1; done
