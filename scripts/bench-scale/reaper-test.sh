#!/usr/bin/env bash
# The server deletes itself at an absolute deadline (reaper.sh, install-reaper.sh),
# and a run starts only if that is armed and the project is this run's alone (armed.sh).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
failed=0
fail() { echo "$1" >&2; failed=1; }
export API_DIR="$tmp/api" BENCH_DIR="$tmp/bench" CURL="$here/fake-api.sh" API=https://api.invalid/v1 \
  METADATA=http://metadata.invalid/hetzner/v1/metadata RETRY_SECONDS=0 POLL_SECONDS=0 LABEL=bench=dw-638
mkdir -p "$API_DIR" "$BENCH_DIR"
now=1800000000
created=$((now - 600))
fresh() {
  rm -rf "$API_DIR" "$BENCH_DIR"; mkdir -p "$API_DIR" "$BENCH_DIR"
  cat > "$API_DIR/server.json" <<'JSON'
{"server":{"id":4242,"created":"2027-01-15T08:00:00+00:00","protection":{"delete":false},"labels":{},"datacenter":{"location":{"name":"fsn1"}},"server_type":{"prices":[{"location":"nbg1","price_hourly":{"net":"9.0000"}},{"location":"fsn1","price_hourly":{"net":"0.7267"}}]}}}
JSON
  echo '{"servers":[{"id":4242}]}' > "$API_DIR/servers.json"
  echo secret-token > "$tmp/token-src"
}
cat > "$tmp/systemctl" <<'SH'
#!/usr/bin/env bash
case "$*" in "is-active bench-reaper.timer") [ "${TIMER:-active}" = active ] && echo active || { echo inactive; exit 3; } ;; esac
SH
chmod +x "$tmp/systemctl"
export SYSTEMCTL="$tmp/systemctl" SYSTEMD_DIR="$tmp/systemd" CREATED_EPOCH_OVERRIDE="$created" NOW="$now" NO_IPTABLES=1 NO_SYSTEMD=1

# --- install: validates the token with a real write, caches the id, fixes an absolute deadline
fresh
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 || fail "install failed on a good server: $(cat "$tmp/out")"
[ "$(cat "$BENCH_DIR/server-id")" = 4242 ] || fail "the server id was not kept"
[ "$(cat "$BENCH_DIR/deadline-epoch")" = $((created + 6 * 3600 - 600)) ] || fail "the deadline is not creation + hours - 10 min"
grep -q '^PUT .*servers/4242' "$API_DIR/calls" || fail "install did not try a write with the token"
[ ! -e "$tmp/token-src" ] || fail "the token's source file was left"
[ "$(stat -c %a "$BENCH_DIR/token")" = 600 ] || fail "the token file is not mode 600"
[ "$(stat -c %a "$BENCH_DIR/auth-header")" = 600 ] || fail "the header file is not mode 600"
grep -q "Bearer secret-token" "$BENCH_DIR/auth-header" || fail "no header file"
grep -q "secret-token" "$API_DIR/calls" && fail "the token reached a command line"
grep -q "secret-token" "$tmp/out" && fail "the token was printed"
# A token that cannot write, or a protected server, or a project with another server: no timer.
fresh; touch "$API_DIR/readonly"
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 && fail "a read-only token was accepted"
grep -q "DELETE THIS SERVER BY HAND" "$tmp/out" || fail "a token that cannot write must say the server needs deleting by hand"
[ -s "$BENCH_DIR/deadline-epoch" ] || fail "a refused install left the server with no deadline"
[ -s "$BENCH_DIR/refused" ] || fail "a refused install left no refusal for armed.sh"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a refused install"
fresh; sed -i "s/\"delete\":false/\"delete\":true/" "$API_DIR/server.json"
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 && fail "a delete-protected server was accepted"
fresh; echo '{"servers":[{"id":4242},{"id":7}]}' > "$API_DIR/servers.json"
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 && fail "a project with another server was accepted"
grep -q "other servers" "$tmp/out" || fail "install did not say why"
grep -q "DELETE THIS SERVER BY HAND" "$tmp/out" && fail "a refusal that still deletes itself said to delete by hand"
[ -s "$BENCH_DIR/deadline-epoch" ] || fail "a project with another server left the billing server with no deadline"
# When the API read fails the deadline counts from BOOT (now minus uptime), not from install time: a token sent late must not move it later.
echo 7200 > "$tmp/uptime"
fresh; rm "$API_DIR/server.json"
UPTIME_FILE="$tmp/uptime" "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1 && fail "an unreadable server was accepted"
want=$(( $(date +%s) - 7200 ))
got="$(cat "$BENCH_DIR/created-epoch")"
[ "$(( got - want ))" -ge -5 ] && [ "$(( got - want ))" -le 5 ] || fail "the deadline was not counted from boot (created $got, boot $want)"
fresh; echo 99 > "$API_DIR/metadata-down"
UPTIME_FILE="$tmp/uptime" "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1 && fail "an install without an id was accepted"
got="$(cat "$BENCH_DIR/created-epoch")"
[ "$(( got - want ))" -ge -5 ] && [ "$(( got - want ))" -le 5 ] || fail "without an id the deadline was not counted from boot"
rm -f "$API_DIR/metadata-down"
# No readable uptime must not stop the install before the timer exists.
fresh
UPTIME_FILE="$tmp/no-such-uptime" "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1 || fail "a missing uptime file stopped the install"
[ -s "$BENCH_DIR/deadline-epoch" ] || fail "a missing uptime file left the server with no deadline"
# Hetzner is moving the server's location from datacenter.location to location: either is read.
fresh; python3 -I - "$API_DIR/server.json" <<'PY'
import json, sys
p = sys.argv[1]
d = json.load(open(p))
d["server"]["location"] = d["server"].pop("datacenter")["location"]
json.dump(d, open(p, "w"))
PY
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 || fail "a server with its location at the top level was refused: $(cat "$tmp/out")"
# "datacenter": null with no top-level location is a server whose price cannot be found, not a crash.
fresh; python3 -I - "$API_DIR/server.json" <<'PY'
import json, sys
p = sys.argv[1]
d = json.load(open(p))
d["server"]["datacenter"] = None
json.dump(d, open(p, "w"))
PY
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 && fail "a server with no location was accepted"
grep -q "no hourly price" "$tmp/out" || fail "a null datacenter was not reported as an unknown price: $(cat "$tmp/out")"
grep -q "DELETE THIS SERVER BY HAND" "$tmp/out" && fail "a null datacenter was taken for a token problem"
# One blip of the API or the metadata service is survived.
fresh; echo 1 > "$API_DIR/blips"
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 || fail "one failed call stopped the install: $(cat "$tmp/out")"
# A server type dearer than the budget was made for is refused (and still armed).
fresh; sed -i 's/"net":"0.7267"/"net":"1.5000"/' "$API_DIR/server.json"
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 && fail "a dearer server type was accepted"
grep -q "costs EUR" "$tmp/out" || fail "install did not say the price is wrong"
# No price for the server's location: refused (and armed), not skipped.
fresh; sed -i 's/"location":"fsn1"/"location":"hel1"/' "$API_DIR/server.json"
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 && fail "a server with no known price was accepted"
grep -q "price" "$tmp/out" || fail "install did not say the price is unknown"
# The server type is read at ITS location, not the first listed (nbg1 at 9.0 is not this server's).
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1 || fail "the first listed price was used instead of the server's location"
# The metadata service never answers: the timer is armed anyway (the reaper asks again at the deadline) and the install says so loudly.
fresh; echo 99 > "$API_DIR/metadata-down"
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 && fail "an install without a server id was accepted"
grep -q "DELETE THIS SERVER BY HAND" "$tmp/out" || fail "no loud word that the server must be deleted by hand"
[ -s "$BENCH_DIR/refused" ] || fail "no refusal recorded without a server id"
rm -f "$API_DIR/metadata-down"
[ -s "$BENCH_DIR/deadline-epoch" ] || fail "a dear server was left with no deadline"

# --- tick: nothing before the deadline, the delete flow after it
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1
NOW=$((now + 3600)) "$here/reaper.sh" tick > "$tmp/out" 2>&1 || fail "a tick before the deadline failed"
grep -q '^DELETE' "$API_DIR/calls" && fail "a tick before the deadline deleted"
# After a reboot nothing resets: the deadline is a clock time.
NOW=$((created + 6 * 3600 - 600)) "$here/reaper.sh" tick > "$tmp/out" 2>&1 || fail "a tick at the deadline failed: $(cat "$tmp/out")"
grep -q '^DELETE .*servers/4242' "$API_DIR/calls" || fail "the server was not deleted at the deadline"
[ ! -e "$API_DIR/server.json" ] || fail "the server is still there"
grep -q "secret-token" "$API_DIR/calls" "$tmp/out" && fail "the token reached a log or command line"
# It does not ask the metadata service at fire time (the id was kept).
# --- the delete is retried on a 500, and a 422 (protected) is loud and goes on trying
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1
FAIL_FIRST_DELETE=1 NOW=$((created + 7 * 3600)) "$here/reaper.sh" tick > "$tmp/out" 2>&1 || fail "gave up after one 500"
[ "$(grep -c '^DELETE .*servers/4242' "$API_DIR/calls")" -ge 2 ] || fail "no second delete after a 500"
grep -q "500" "$tmp/out" || fail "the status was not logged"
# --- it deletes the server and nothing else: it runs on that server, so
# whatever it did after the server is gone would never run.
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1
echo '{"volumes":[{"id":11}]}' > "$API_DIR/volumes_label.json"
NOW=$((created + 7 * 3600)) "$here/reaper.sh" tick > "$tmp/out" 2>&1 || fail "the delete flow failed"
grep -q '^DELETE .*servers/4242' "$API_DIR/calls" || fail "the server was not deleted"
grep -q '^DELETE .*\(volumes\|primary_ips\|floating_ips\)' "$API_DIR/calls" && fail "the reaper deleted something that is not the server"
# `now` deletes before the deadline (a run that has finished).
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1
NOW=$((now + 60)) "$here/reaper.sh" now > "$tmp/out" 2>&1 || fail "reaper now failed"
grep -q '^DELETE .*servers/4242' "$API_DIR/calls" || fail "reaper now did not delete"

# --- armed.sh
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 || fail "armed.sh refused an armed server: $(cat "$tmp/out")"
grep -q "^resources: servers/4242" "$tmp/out" || fail "armed.sh did not record the ids"
TIMER=inactive NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a stopped timer"
NOW=$((created + 6 * 3600)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a server past its deadline"
grep -q "past its deadline" "$tmp/out" || fail "armed.sh did not say past its deadline"
NOW=$((created + 4 * 3600)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted too little time left"
grep -q "left" "$tmp/out" || fail "armed.sh did not say how little is left"
echo $((created + 30 * 3600)) > "$BENCH_DIR/deadline-epoch"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a deadline over the budget"
grep -q "over the budget" "$tmp/out" || fail "armed.sh did not say over the budget"
echo $((created + 6 * 3600 - 600)) > "$BENCH_DIR/deadline-epoch"
# The project is this run's alone: another server, or a volume that is not the run's.
echo '{"servers":[{"id":4242},{"id":8}]}' > "$API_DIR/servers.json"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a project with another server"
grep -q "other server" "$tmp/out" || fail "armed.sh did not name the other server"
echo '{"servers":[{"id":4242}]}' > "$API_DIR/servers.json"
# The test needs no volume, floating address or kept primary address: any is refused, labelled or not.
for v in '{"id":99,"labels":{}}' '{"id":99,"labels":{"bench":"dw-638"}}'; do
  echo "{\"volumes\":[$v]}" > "$API_DIR/volumes.json"
  NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a volume: $v"
  grep -q "volume 99" "$tmp/out" || fail "armed.sh did not name the volume"
done
echo '{"volumes":[]}' > "$API_DIR/volumes.json"
echo '{"floating_ips":[{"id":5}]}' > "$API_DIR/floating_ips.json"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a floating address"
grep -q "floating_ip 5" "$tmp/out" || fail "armed.sh did not name the floating address"
echo '{"floating_ips":[]}' > "$API_DIR/floating_ips.json"
echo '{"primary_ips":[{"id":6,"auto_delete":false}]}' > "$API_DIR/primary_ips.json"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a primary address that is kept"
grep -q "primary_ip 6" "$tmp/out" || fail "armed.sh did not name the primary address"
echo '{"primary_ips":[{"id":6,"auto_delete":true,"assignee_id":9}]}' > "$API_DIR/primary_ips.json"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a primary address of another server"
echo '{"primary_ips":[{"id":6,"auto_delete":true,"assignee_id":4242}]}' > "$API_DIR/primary_ips.json"
NOW=$((now + 60)) "$here/armed.sh" > /dev/null 2>&1 || fail "armed.sh refused a primary address that goes with the server"
echo '{"primary_ips":[]}' > "$API_DIR/primary_ips.json"
mkdir -p "$tmp/shim"; printf '#!/usr/bin/env bash\necho "$*" >> "%s/grep.args"\nexec /usr/bin/grep "$@"\n' "$tmp" > "$tmp/shim/grep"; chmod +x "$tmp/shim/grep"
NOW=$((now + 60)) PATH="$tmp/shim:$PATH" "$here/armed.sh" > /dev/null 2>&1
grep -q "secret-token" "$tmp/grep.args" 2> /dev/null && fail "the token reached grep's command line"
echo "#cloud-config runcmd: [echo secret-token]" > "$API_DIR/userdata"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a token in the user-data"
grep -q "user-data" "$tmp/out" || fail "armed.sh did not say the token is in the user-data"
grep -q "secret-token" "$tmp/out" && fail "armed.sh printed the token"
rm -f "$API_DIR/userdata"
touch "$API_DIR/userdata-down"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh took an unanswered user-data check for clean"
rm -f "$API_DIR/userdata-down"
rm "$BENCH_DIR/token"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted no token"
# An API that does not answer is not an empty project.
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1
CURL=/nonexistent NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh took no answer for an empty project"
exit "$failed"
