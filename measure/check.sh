#!/bin/bash
# check.sh IMAGE : before any run, show on real MinIO that 503s reach log puts
# and nothing else, that the row check can fail, and that a killed node is
# started again and checked. No result is taken from these.
set -eu
here=$(dirname "$(readlink -f "$0")")
image=$1
out="$here/out"
mkdir -p "$out"
. "$here/node.sh"
load() { python3 -I -u "$here/load.py" "$1" $api $metrics "$2" node "$out/rows.json" "${@:3}"; }
fail() { echo "CHECK FAILED: $*"; exit 1; }
# verify WANTED_EXIT TEXT : the check ends as wanted and says TEXT.
verify() {
  rc=0
  load verify 0 > "$out/check.verify" 2>&1 || rc=$?
  grep -E '^t1:|^VERIFY' "$out/check.verify" || cat "$out/check.verify"
  [ "$rc" = "$1" ] && grep -q "$2" "$out/check.verify" || fail "wanted exit $1 and '$2', got exit $rc"
}
probe() { python3 -I "$here/s3sig.py" status "$1" 127.0.0.1:59002 "/$db/t/0/$2" "$3" || fail "$1 $2 was not $3"; }

fresh "$image"
# Signed requests verify through the proxy, and only a log put is refused.
probe PUT log/a.log 200
curl -sf -X POST "$control/throttle?seconds=20" >/dev/null
probe PUT log/a.log 503
probe PUT segment/a.segment 200
probe PUT manifest/a.manifest 200
probe GET log/a.log 200
probe DELETE log/a.log 204
curl -sf -X POST $control/reset >/dev/null

node "$image" 2g
load throttle 30 $control 0 0
verify 0 '^t1: .* missing 0 wrong 0 '
load drop 0
verify 1 '^t1: .* missing 1 wrong 0 '
load alter 0
verify 1 '^t1: .* missing 1 wrong 1 '
echo "CHECK OK: a removed row and an altered row were both caught"
docker rm -f node >/dev/null

# A throttled run that is killed: started again, and every row checked.
KILL_AT=40 SECONDS_OF_LOAD=60 THROTTLE_AT=20 bash "$here/run.sh" "$image" main smoke 10 85 smoke
python3 -I - "$out" <<'EOF'
import json, sys
run = json.load(open(sys.argv[1] + "/smoke.run.json"))
proxy = json.load(open(sys.argv[1] + "/smoke.proxy.json"))
assert run["rows"] == "ok" and "running=false" in run["after_load"] and "restart_2g" in run, run
assert proxy["refused_log"] > 0 and proxy["refused_other"] == 0 and proxy["upstream_errors"] == 0, proxy
print("CHECK OK: a killed node was started again and its rows checked")
EOF
