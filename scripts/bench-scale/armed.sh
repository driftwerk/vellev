#!/usr/bin/env bash
# Whether this server will delete itself in time (DW-638); run.sh refuses to
# start unless it does. Its deadline is in HOURS_FILE (install-reaper.sh) and
# must be within what budget.sh allows; its timer must be active; the token
# must be there.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
systemctl_bin="${SYSTEMCTL:-systemctl}"
hours_file="${HOURS_FILE:-/etc/bench/deadline-hours}"
token_file="${TOKEN_FILE:-/etc/bench/token}"
if [ ! -s "$token_file" ]; then
  echo "armed.sh: no token at $token_file: the server cannot delete itself" >&2
  exit 1
fi
if [ ! -s "$hours_file" ]; then
  echo "armed.sh: no deadline in $hours_file: the server was not armed" >&2
  exit 1
fi
if [ "$("$systemctl_bin" is-active bench-reaper.timer 2> /dev/null || true)" != active ]; then
  echo "armed.sh: bench-reaper.timer is not active" >&2
  exit 1
fi
hours="$(cat "$hours_file")"
allowed="$("$here/budget.sh")"
if awk -v h="$hours" -v a="$allowed" 'BEGIN { exit !(h > a) }'; then
  echo "armed.sh: the deadline is $hours h, over the budget of $allowed h" >&2
  exit 1
fi
echo "armed.sh: this server deletes itself after $hours h (budget $allowed h)"
