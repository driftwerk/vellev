#!/usr/bin/env bash
# DW-1214 scratch: the node's database and stand-in embedding server.
set -euo pipefail
docker network create prove
docker run -d --name pg --network prove -e POSTGRES_USER=vellev -e POSTGRES_PASSWORD=vellev -e POSTGRES_DB=vellev postgres:17
docker run -d --name embed --network prove -v "$PWD/measure:/m:ro" python:3-slim python -u /m/embed.py
sleep 10
until docker exec pg pg_isready -h 127.0.0.1 -U vellev; do sleep 1; done
