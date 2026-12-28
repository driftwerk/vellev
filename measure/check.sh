#!/bin/bash
# check.sh IMAGE : before any run, show that the row check can fail and that a
# final refusal is handled. Scratch nodes of its own; no result is taken from them.
set -eu
here=$(dirname "$(readlink -f "$0")")
image=$1
out="$here/out"
mkdir -p "$out"
api=http://127.0.0.1:58152 metrics=http://127.0.0.1:58153
python3 -I "$here/judge_speed.py" self-test

start() { # DB [ENV]
  docker exec pg psql -q -U vellev -c "create database $1" >/dev/null
  docker rm -f node >/dev/null 2>&1 || true
  docker volume rm data >/dev/null 2>&1 || true
  docker volume create data >/dev/null
  docker run --rm -u 0 -v data:/data -v models:/models --entrypoint chown "$image" 10001:10001 /data /models
  docker run -d --name node --network prove --memory=2g --memory-swap=2g --cpus=3 \
    -p 127.0.0.1:58152:8080 -p 127.0.0.1:58153:9464 -v data:/data -v models:/var/lib/vellev/models \
    -e VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/$1 -e VELLEV_STORE=file:///data/store \
    -e VELLEV_CACHE_DIR=/data/cache -e VELLEV_API_KEYS=dev-key -e VELLEV_MEMORY_MB=512 \
    ${2:+-e $2} -e VELLEV_METRICS_LISTEN=0.0.0.0:9464 "$image" >/dev/null
  for _ in $(seq 600); do curl -sf $api/health/ready >/dev/null && return 0; sleep 0.5; done
  docker logs --tail 40 node; return 1
}
load() { python3 -I -u "$here/load.py" "$1" $api $metrics "$2" node "$out/$3.json"; }
# verify NAME WANTED_EXIT TEXT : the check ends as wanted and says TEXT.
verify() {
  rc=0
  load verify 0 "$1" > "$out/check.verify" 2>&1 || rc=$?
  cat "$out/check.verify"
  [ "$rc" = "$2" ] && grep -q "$3" "$out/check.verify" || { echo "CHECK FAILED: wanted exit $2 and '$3', got exit $rc"; exit 1; }
}

start check_rows
load production 30 rows
# The restart's probe: deleting a row that is not there is answered 200.
[ "$(curl -s -o /dev/null -w '%{http_code}' -X POST $api/v1/tenants/t1/changes -H 'authorization: Bearer dev-key' \
  -H 'content-type: application/json' -d '{"changes":[{"op":"delete","collection":"docs","id":"ffffffff-0000-4000-8000-000000000000"}]}')" = 200 ] \
  || { echo "CHECK FAILED: the restart's probe write is not answered 200"; exit 1; }
verify rows 0 '^t1: .* missing 0 wrong 0 '
load drop 0 rows
verify rows 1 '^t1: .* missing 1 wrong 0 '
load alter 0 rows
verify rows 1 '^t1: .* missing 1 wrong 1 '
echo "CHECK OK: a removed row and an altered row were both caught"

# A share of 1% is met in seconds, so 507s come.
start check_refused VELLEV_TENANT_MEMORY_PERCENT=1
load burst 45 refused
python3 -I -c 'import json,sys; s=json.load(open(sys.argv[1]))["statuses"]["write"]; assert s.get("507",0)>0, s; print("CHECK OK: final refusals", s)' "$out/refused.sum.json"
verify refused 0 '^VERIFY OK'
docker rm -f node >/dev/null
