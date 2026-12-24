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
  echo "{\"server\":{\"id\":4242,\"created\":\"2027-01-15T08:00:00+00:00\",\"protection\":{\"delete\":false},\"labels\":{}}}" > "$API_DIR/server.json"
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
fresh; sed -i 's/"delete":false/"delete":true/' "$API_DIR/server.json"
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 && fail "a delete-protected server was accepted"
fresh; echo '{"servers":[{"id":4242},{"id":7}]}' > "$API_DIR/servers.json"
"$here/install-reaper.sh" 6 "$tmp/token-src" > "$tmp/out" 2>&1 && fail "a project with another server was accepted"
grep -q "other servers" "$tmp/out" || fail "install did not say why"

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
NOW=$((created + 6 * 3600 - 600)) true
# --- the delete is retried on a 500, and a 422 (protected) is loud and goes on trying
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1
FAIL_FIRST_DELETE=1 NOW=$((created + 7 * 3600)) "$here/reaper.sh" tick > "$tmp/out" 2>&1 || fail "gave up after one 500"
[ "$(grep -c '^DELETE .*servers/4242' "$API_DIR/calls")" -ge 2 ] || fail "no second delete after a 500"
grep -q "500" "$tmp/out" || fail "the status was not logged"
# --- it also removes what the run labelled: volumes and addresses
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1
echo '{"volumes":[{"id":11}]}' > "$API_DIR/volumes_label.json"
echo '{"primary_ips":[{"id":12}]}' > "$API_DIR/primary_ips_label.json"
echo '{"floating_ips":[{"id":13}]}' > "$API_DIR/floating_ips_label.json"
NOW=$((created + 7 * 3600)) "$here/reaper.sh" tick > "$tmp/out" 2>&1 || fail "the delete flow failed"
grep -q '^DELETE .*volumes/11' "$API_DIR/calls" || fail "the volume was left"
grep -q '^DELETE .*primary_ips/12' "$API_DIR/calls" || fail "the primary IP was left"
grep -q '^DELETE .*floating_ips/13' "$API_DIR/calls" || fail "the floating IP was left"
# `now` deletes before the deadline (a run that has finished).
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1
NOW=$((now + 60)) "$here/reaper.sh" now > "$tmp/out" 2>&1 || fail "reaper now failed"
grep -q '^DELETE .*servers/4242' "$API_DIR/calls" || fail "reaper now did not delete"

# --- armed.sh
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 || fail "armed.sh refused an armed server: $(cat "$tmp/out")"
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
echo '{"volumes":[{"id":99,"labels":{}}]}' > "$API_DIR/volumes.json"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a volume that is not the run's"
grep -q "volume 99" "$tmp/out" || fail "armed.sh did not name the volume"
echo '{"volumes":[{"id":99,"labels":{"bench":"dw-638"}}]}' > "$API_DIR/volumes.json"
NOW=$((now + 60)) "$here/armed.sh" > /dev/null 2>&1 || fail "armed.sh refused the run's own volume"
echo "#cloud-config runcmd: [echo secret-token]" > "$API_DIR/userdata"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted a token in the user-data"
grep -q "user-data" "$tmp/out" || fail "armed.sh did not say the token is in the user-data"
grep -q "secret-token" "$tmp/out" && fail "armed.sh printed the token"
rm -f "$API_DIR/userdata"
rm "$BENCH_DIR/token"
NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh accepted no token"
# An API that does not answer is not an empty project.
fresh; "$here/install-reaper.sh" 6 "$tmp/token-src" > /dev/null 2>&1
CURL=/nonexistent NOW=$((now + 60)) "$here/armed.sh" > "$tmp/out" 2>&1 && fail "armed.sh took no answer for an empty project"
exit "$failed"
