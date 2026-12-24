#!/usr/bin/env bash
# The server deletes itself at its deadline (reaper.sh), and a run starts only
# if that is armed (armed.sh).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
failed=0
fail() { echo "$1" >&2; failed=1; }

# A curl that records its arguments, answers the metadata with an id, and
# fails the first DELETE (the API is not always there at once).
cat > "$tmp/curl" <<'SH'
#!/usr/bin/env bash
echo "$*" >> "$CALLS"
case "$*" in
  *instance-id*) echo 4242 ;;
  *-X\ DELETE*)
    n=$(grep -c -- '-X DELETE' "$CALLS")
    if [ "${FAIL_DELETES:-0}" = 1 ] && [ "$n" -eq 1 ]; then exit 22; fi
    ;;
esac
SH
chmod +x "$tmp/curl"
echo "secret-token" > "$tmp/token"

CALLS="$tmp/calls1" CURL="$tmp/curl" TOKEN_FILE="$tmp/token" RETRY_SECONDS=0 API=https://api.invalid/v1 \
  METADATA=http://metadata.invalid "$here/reaper.sh" > /dev/null 2>&1 || fail "reaper failed on a good run"
grep -q 'instance-id' "$tmp/calls1" || fail "the reaper did not ask who it is"
grep -q -- '-X DELETE https://api.invalid/v1/servers/4242' "$tmp/calls1" || fail "the reaper did not delete server 4242"
grep -q 'Authorization: Bearer secret-token' "$tmp/calls1" || fail "the reaper sent no token"

# The first delete fails: it tries again.
CALLS="$tmp/calls2" CURL="$tmp/curl" TOKEN_FILE="$tmp/token" RETRY_SECONDS=0 API=https://api.invalid/v1 \
  METADATA=http://metadata.invalid FAIL_DELETES=1 "$here/reaper.sh" > /dev/null 2>&1 || fail "reaper gave up after one failure"
[ "$(grep -c -- '-X DELETE' "$tmp/calls2")" -ge 2 ] || fail "the reaper did not try again"

# No token: it says so and fails (the run is not to start without one).
if CALLS="$tmp/calls3" CURL="$tmp/curl" TOKEN_FILE="$tmp/none" RETRY_SECONDS=0 "$here/reaper.sh" > "$tmp/out3" 2>&1; then
  fail "the reaper went on without a token"
fi
grep -q "no token" "$tmp/out3" || fail "the reaper did not say the token is missing"
# The token never reaches a log.
grep -q "secret-token" "$tmp/out3" "$tmp/calls1" 2>/dev/null && grep -v 'Authorization' "$tmp/out3" | grep -q "secret-token" && fail "the token was printed"

# armed.sh: the timer is active and its hours are within the budget.
cat > "$tmp/systemctl" <<'SH'
#!/usr/bin/env bash
case "$*" in
  "is-active bench-reaper.timer") [ "${TIMER:-active}" = active ] && echo active || { echo inactive; exit 3; } ;;
esac
SH
chmod +x "$tmp/systemctl"
echo 6 > "$tmp/hours"
SYSTEMCTL="$tmp/systemctl" HOURS_FILE="$tmp/hours" TOKEN_FILE="$tmp/token" "$here/armed.sh" > /dev/null 2>&1 || fail "armed.sh refused an armed server"
if SYSTEMCTL="$tmp/systemctl" TIMER=inactive HOURS_FILE="$tmp/hours" TOKEN_FILE="$tmp/token" "$here/armed.sh" > /dev/null 2>&1; then
  fail "armed.sh accepted a timer that is not running"
fi
echo 7 > "$tmp/hours"
if SYSTEMCTL="$tmp/systemctl" HOURS_FILE="$tmp/hours" TOKEN_FILE="$tmp/token" "$here/armed.sh" > "$tmp/out" 2>&1; then
  fail "armed.sh accepted 7 hours"
fi
grep -q "over the budget" "$tmp/out" || fail "armed.sh did not say why"
if SYSTEMCTL="$tmp/systemctl" HOURS_FILE="$tmp/none" TOKEN_FILE="$tmp/token" "$here/armed.sh" > /dev/null 2>&1; then
  fail "armed.sh accepted a server with no deadline file"
fi
exit "$failed"
