#!/usr/bin/env bash
# Results leave the server as they are made (ship.sh).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
failed=0
fail() { echo "$1" >&2; failed=1; }
cat > "$tmp/rsync" <<'SH'
#!/usr/bin/env bash
echo "$*" >> "$CALLS"
[ "${RSYNC_FAIL:-0}" = 1 ] && exit 23
exit 0
SH
chmod +x "$tmp/rsync"
mkdir -p "$tmp/work/results"
echo line > "$tmp/work/run.log"
# Once: copies the log and the results dir to DEST.
CALLS="$tmp/calls" RSYNC="$tmp/rsync" "$here/ship.sh" once "$tmp/work" bench@elsewhere.invalid:/keep/run1 || fail "ship once failed"
grep -q "$tmp/work/run.log" "$tmp/calls" || fail "the log was not shipped"
grep -q "$tmp/work/results" "$tmp/calls" || fail "the results were not shipped"
grep -q "bench@elsewhere.invalid:/keep/run1" "$tmp/calls" || fail "nothing went to DEST"
# A failed copy is an error, not silence.
if RSYNC_FAIL=1 CALLS="$tmp/calls" RSYNC="$tmp/rsync" "$here/ship.sh" once "$tmp/work" bench@elsewhere.invalid:/keep/run1 2> /dev/null; then
  fail "a failed copy was reported as done"
fi
# Loop: copies more than once, and stops when told.
: > "$tmp/calls"
CALLS="$tmp/calls" RSYNC="$tmp/rsync" INTERVAL=1 "$here/ship.sh" loop "$tmp/work" bench@elsewhere.invalid:/keep/run1 &
pid=$!
sleep 3.5
kill "$pid" 2> /dev/null || true
wait "$pid" 2> /dev/null || true
[ "$(grep -c "run.log" "$tmp/calls")" -ge 2 ] || fail "the loop did not copy again"
exit "$failed"
