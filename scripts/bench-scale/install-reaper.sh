#!/usr/bin/env bash
# Arm the server's own deletion (DW-638): run as root by cloud-init, the first
# thing, when the server is made. install-reaper.sh HOURS TOKEN_FILE_SOURCE
# HOURS is budget.sh's answer; the timer counts from boot, three minutes
# earlier than HOURS, so that the delete is accepted before the hour is out.
# The token is moved to /etc/bench/token (mode 600, root only).
set -euo pipefail
hours="${1:?hours}"
source_token="${2:?a file holding the project token}"
here="$(cd "$(dirname "$0")" && pwd)"
install -d -m 700 /etc/bench
install -m 600 "$source_token" /etc/bench/token
shred -u "$source_token" 2> /dev/null || rm -f "$source_token"
install -m 755 "$here/reaper.sh" /usr/local/bin/bench-reaper
echo "$hours" > /etc/bench/deadline-hours
minutes="$(awk -v h="$hours" 'BEGIN { m = int(h * 60) - 3; if (m < 1) m = 1; print m }')"
cat > /etc/systemd/system/bench-reaper.service << UNIT
[Unit]
Description=Delete this server (DW-638 budget)
[Service]
Type=oneshot
ExecStart=/usr/local/bin/bench-reaper
UNIT
cat > /etc/systemd/system/bench-reaper.timer << UNIT
[Unit]
Description=Delete this server at its deadline
[Timer]
OnBootSec=${minutes}min
AccuracySec=1s
[Install]
WantedBy=timers.target
UNIT
systemctl daemon-reload
systemctl enable --now bench-reaper.timer
