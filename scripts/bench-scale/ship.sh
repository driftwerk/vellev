#!/usr/bin/env bash
# Copy a run's results off the server (DW-638), so that a stop leaves figures.
#   ship.sh check DEST          a probe file is put there: an error if not
#   ship.sh once WORK DEST      a copy, now, tried TRIES (5) times: an error if it fails
#   ship.sh loop WORK DEST      a copy every INTERVAL seconds (30) until killed
# WORK holds run.log (every figure the bench makes is logged as it is made:
# each recall pass, timed point, disk report) and results/ (results.json and
# the summary, written when an engine's run ends). DEST is where to, as rsync
# takes it: a host that is NOT this server and NOT one that anything else depends on,
# arranged by the owner, with a directory of its own for this run (a second run
# into the same one would overwrite the first). ship.sh check proves it can be
# written to before the run starts.
set -uo pipefail
mode="${1:?check, once or loop}"
if [ "$mode" = check ]; then work=""; dest="${2:?DEST}"; else work="${2:?WORK}"; dest="${3:?DEST}"; fi
rsync_bin="${RSYNC:-rsync}"
interval="${INTERVAL:-30}"
tries="${TRIES:-5}"
pause="${PAUSE:-10}"
# No prompt may stop it (a host key or a password would hang for good), and a
# stalled connection ends after 60 s.
opts=(-a --partial --timeout=60 -e "ssh -o BatchMode=yes -o ConnectTimeout=20 -o ServerAliveInterval=15")
copy() {
  local status=0
  if [ -e "$work/run.log" ]; then "$rsync_bin" "${opts[@]}" "$work/run.log" "$dest/" || status=$?; else echo "ship: no $work/run.log to copy" >&2; status=1; fi
  [ -d "$work/results" ] && { "$rsync_bin" "${opts[@]}" "$work/results" "$dest/" || status=$?; }
  return "$status"
}
case "$mode" in
  check)
    # Before hours of work: can a file be put there at all?
    probe="$(mktemp -d)"; echo ok > "$probe/ship-check"
    "$rsync_bin" "${opts[@]}" "$probe/ship-check" "$dest/" || { rm -rf "$probe"; echo "ship: $dest cannot be written to" >&2; exit 1; }
    rm -rf "$probe" ;;
  once)
    # The last copy is tried again: a blip at the very end must not lose the result.
    for ((n = 1; n <= tries; n++)); do
      copy && exit 0
      echo "ship: the last copy to $dest failed ($n of $tries)" >&2
      sleep "$pause"
    done
    exit 1 ;;
  loop)
    while true; do
      copy || echo "ship: a copy to $dest failed, trying again" >&2
      sleep "$interval"
    done
    ;;
  *) echo "ship.sh: check, once or loop" >&2; exit 2 ;;
esac
