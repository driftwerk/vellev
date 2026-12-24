#!/usr/bin/env bash
# Arm the server's own deletion (DW-638): run as root by cloud-init, the first
# thing, when the server is made: install-reaper.sh HOURS TOKEN_FILE
#
# HOURS is budget.sh's answer. The deadline is a clock time, the server's
# creation time (from the API) plus HOURS less ten minutes, fixed here: a
# reboot, a panic or a hang cannot move it. The token is the one of a project
# made for this test alone (Hetzner: read & write): it is checked here with a
# real write (the label put on the server), the server must not be
# delete-protected, and the project must hold no other server. The token goes
# to BENCH_DIR (/etc/bench, root only) and the file it came from is removed;
# curl is given it as `-H @file`, never in a command line. Docker containers
# are cut off from the metadata service (user-data may hold the token).
#   BENCH_DIR CURL API METADATA LABEL (bench=dw-638) NO_IPTABLES NO_SYSTEMD SYSTEMD_DIR
set -euo pipefail
hours="${1:?hours}"
source_token="${2:?a file holding the project token}"
here="$(cd "$(dirname "$0")" && pwd)"
dir="${BENCH_DIR:-/etc/bench}"
curl_bin="${CURL:-curl}"
api="${API:-https://api.hetzner.cloud/v1}"
metadata="${METADATA:-http://169.254.169.254/hetzner/v1/metadata}"
label="${LABEL:-bench=dw-638}"
die() { echo "install-reaper: $*" >&2; exit 1; }

install -d -m 700 "$dir"
umask 077
token="$(tr -d '\n' < "$source_token")"
[ -n "$token" ] || die "the token file is empty"
printf '%s' "$token" > "$dir/token"
printf 'Authorization: Bearer %s\n' "$token" > "$dir/auth-header"
chmod 600 "$dir/token" "$dir/auth-header"
shred -u "$source_token" 2> /dev/null || rm -f "$source_token"
unset token
header="@$dir/auth-header"

id="$("$curl_bin" -fsS --max-time 10 "$metadata/instance-id")" || die "the metadata service did not say who this server is"
[[ "$id" =~ ^[0-9]+$ ]] || die "the metadata service gave '$id' for an id"
echo "$id" > "$dir/server-id"

body="$("$curl_bin" -sS --max-time 20 -H "$header" "$api/servers/$id")" || die "the API did not answer"
read -r created protected < <(python3 -I -c '
import json, sys, datetime
d = json.loads(sys.stdin.read())
s = d["server"]
t = datetime.datetime.fromisoformat(s["created"]).timestamp()
print(int(t), "yes" if s.get("protection", {}).get("delete") else "no")
' <<< "$body" 2> /dev/null) || die "the token cannot read server $id (wrong project, or no rights)"
created="${CREATED_EPOCH_OVERRIDE:-$created}"
[ "$protected" = no ] || die "server $id is delete-protected: it could not delete itself"

key="${label%%=*}"; value="${label#*=}"
code="$("$curl_bin" -sS --max-time 20 -o /dev/null -w '%{http_code}' -X PUT -H "$header" -H 'Content-Type: application/json' \
  -d "{\"labels\":{\"$key\":\"$value\"}}" "$api/servers/$id")" || die "the API did not answer a write"
[[ "$code" =~ ^2 ]] || die "the token cannot write (status $code): it could not delete the server"

others="$("$curl_bin" -sS --max-time 20 -H "$header" "$api/servers" | python3 -I -c '
import json, sys
mine = sys.argv[1]
print(",".join(str(s["id"]) for s in json.loads(sys.stdin.read())["servers"] if str(s["id"]) != mine))
' "$id")" || die "the API did not list the project's servers"
[ -z "$others" ] || die "other servers in this project ($others): it must be one made for this test alone"

deadline="$(awk -v c="$created" -v h="$hours" 'BEGIN { printf "%d", c + h * 3600 - 600 }')"
echo "$created" > "$dir/created-epoch"
echo "$deadline" > "$dir/deadline-epoch"
echo "$hours" > "$dir/deadline-hours"
echo "$label" > "$dir/label"

if [ -z "${NO_IPTABLES:-}" ]; then
  iptables -I DOCKER-USER -d 169.254.169.254 -j DROP 2> /dev/null \
    || echo "install-reaper: could not cut containers off from the metadata service" >&2
fi
if [ -z "${NO_SYSTEMD:-}" ]; then
  units="${SYSTEMD_DIR:-/etc/systemd/system}"
  install -m 755 "$here/reaper.sh" /usr/local/bin/bench-reaper
  cat > "$units/bench-reaper.service" << UNIT
[Unit]
Description=Delete this server once its deadline has passed (DW-638 budget)
[Service]
Type=oneshot
ExecStart=/usr/local/bin/bench-reaper tick
UNIT
  cat > "$units/bench-reaper.timer" << UNIT
[Unit]
Description=Look at the deadline every minute
[Timer]
OnBootSec=60
OnUnitActiveSec=60
AccuracySec=1s
[Install]
WantedBy=timers.target
UNIT
  systemctl daemon-reload
  systemctl enable --now bench-reaper.timer
fi
echo "install-reaper: server $id deletes itself at epoch $deadline (created $created, $hours h less 10 min)"
