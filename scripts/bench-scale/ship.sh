#!/usr/bin/env bash
# Copy a run's results off the server (DW-638), so that a stop leaves figures.
#   ship.sh once WORK DEST      one copy, now: an error if it fails
#   ship.sh loop WORK DEST      a copy every INTERVAL seconds (30) until killed
# WORK holds run.log (every figure the bench makes is logged as it is made:
# each recall pass, timed point, disk report) and results/ (results.json and
# the summary, written when an engine's run ends). DEST is where to, as rsync
# takes it (a host that is not this server), arranged by the owner.
set -uo pipefail
mode="${1:?once or loop}"
work="${2:?WORK}"
dest="${3:?DEST}"
rsync_bin="${RSYNC:-rsync}"
interval="${INTERVAL:-30}"
copy() {
  local status=0
  [ -e "$work/run.log" ] && { "$rsync_bin" -a --partial "$work/run.log" "$dest/" || status=$?; }
  [ -d "$work/results" ] && { "$rsync_bin" -a --partial "$work/results" "$dest/" || status=$?; }
  return "$status"
}
case "$mode" in
  once) copy ;;
  loop)
    while true; do
      copy || echo "ship: a copy to $dest failed, trying again" >&2
      sleep "$interval"
    done
    ;;
  *) echo "ship.sh: once or loop" >&2; exit 2 ;;
esac
