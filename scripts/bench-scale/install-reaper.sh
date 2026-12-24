#!/usr/bin/env bash
# Arm the server's own deletion (DW-638): run as root over ssh as soon as the
# server is made: install-reaper.sh HOURS TOKEN_FILE
#
# HOURS is budget.sh's answer. The deadline is a clock time, the server's
# creation time (from the API) plus HOURS less ten minutes, fixed here: a
# reboot, a panic or a hang cannot move it. The token is the one of a project
# made for this test alone (Hetzner: read & write): it is checked here with a
# real write (the label put on the server), the server must not be
# delete-protected, and the project must hold no other server. The token goes
# to BENCH_DIR (/etc/bench, root only) and the file it came from is removed;
# curl is given it as `-H @file`, never in a command line. Containers on the
# docker bridge are cut off from the metadata service (a --network host one is not).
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

# One blip must not leave a billing server with no timer: every call is tried
# again, and a refusal below (other servers, protection, a write that fails, a
# dearer server type) still arms the timer (which deletes the server only if the
# token can: the by-hand refusals below cannot); it is recorded in $dir/refused,
# which armed.sh refuses to start on, and this script exits 1.
pause="${RETRY_SECONDS:-5}"
try() { # try CMD...: output on stdout, up to 6 attempts
  local out
  for _ in 1 2 3 4 5 6; do
    out="$("$@" 2> /dev/null)" && { printf '%s' "$out"; return 0; }
    sleep "$pause"
  done
  return 1
}
problems=()
byhand=0
id="$(try "$curl_bin" -fsS --max-time 10 "$metadata/instance-id")" || id=""
if [[ "$id" =~ ^[0-9]+$ ]]; then
  echo "$id" > "$dir/server-id"
else
  # No id: the reaper asks the metadata service again at the deadline.
  rm -f "$dir/server-id"
  id=""
  problems+=("the metadata service did not say who this server is: the timer will ask again at the deadline, but nothing is proved")
  byhand=1
fi

# Until the API says when the server was made, count from boot (now minus
# uptime): about the real creation (boot comes a little after it; the 10
# minutes absorb that), so a token sent late cannot move the deadline later
# than the budget allows.
created="$(awk -v now="$(date +%s)" '{ printf "%d", now - $1 }' "${UPTIME_FILE:-/proc/uptime}" 2> /dev/null)" || created="$(date +%s)"
protected=no
if [ -n "$id" ]; then
  if body="$(try "$curl_bin" -fsS --max-time 20 -H "$header" "$api/servers/$id")" \
    && parsed="$(python3 -I -c '
import json, sys, datetime
s = json.loads(sys.stdin.read())["server"]
t = datetime.datetime.fromisoformat(s["created"]).timestamp()
loc = (s.get("location") or (s.get("datacenter") or {}).get("location") or {}).get("name", "")
net = "-"
for p in s.get("server_type", {}).get("prices", []):
    if p.get("location") == loc and loc:
        net = p["price_hourly"]["net"]
print(int(t), "yes" if s.get("protection", {}).get("delete") else "no", net)
' <<< "$body" 2> /dev/null)"; then
    read -r created protected net <<< "$parsed"
    created="${CREATED_EPOCH_OVERRIDE:-$created}"
    if [ "$net" = "-" ]; then
      problems+=("no hourly price for this server's location in the API's answer: the cost cannot be checked")
    elif awk -v n="$net" -v p="${PRICE_EUR_HOUR:-0.7267}" 'BEGIN { exit !(n > p * 1.01) }'; then
      problems+=("the server type costs EUR $net an hour before VAT, the budget was made for ${PRICE_EUR_HOUR:-0.7267}: set PRICE_EUR_HOUR and the hours again")
    fi
  else
    problems+=("the token cannot read server $id (wrong project, no rights, or the API did not answer): the deadline counts from boot, and the reaper's delete will fail too")
    byhand=1
  fi
  [ "$protected" = no ] || { problems+=("server $id is delete-protected: it could not delete itself"); byhand=1; }

  key="${label%%=*}"; value="${label#*=}"
  code="$(try "$curl_bin" -sS --max-time 20 -o /dev/null -w '%{http_code}' -X PUT -H "$header" -H 'Content-Type: application/json' \
    -d "{\"labels\":{\"$key\":\"$value\"}}" "$api/servers/$id")" || code=none
  if ! [[ "$code" =~ ^2 ]]; then
    problems+=("the token cannot write (status $code): it could not delete the server")
    byhand=1
  fi

  if others="$(try "$curl_bin" -sS --max-time 20 -H "$header" "$api/servers" | python3 -I -c '
import json, sys
mine = sys.argv[1]
print(",".join(str(s["id"]) for s in json.loads(sys.stdin.read())["servers"] if str(s["id"]) != mine))
' "$id" 2> /dev/null)"; then
    [ -z "$others" ] || problems+=("other servers in this project ($others): it must be one made for this test alone")
  else
    problems+=("the API did not list the project's servers")
  fi
fi

deadline="$(awk -v c="$created" -v h="$hours" 'BEGIN { printf "%d", c + h * 3600 - 600 }')"
echo "$created" > "$dir/created-epoch"
echo "$deadline" > "$dir/deadline-epoch"
echo "$hours" > "$dir/deadline-hours"
echo "$label" > "$dir/label"
rm -f "$dir/refused"
[ "${#problems[@]}" = 0 ] || printf '%s\n' "${problems[@]}" > "$dir/refused"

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
OnActiveSec=60
OnBootSec=60
OnUnitActiveSec=60
AccuracySec=1s
[Install]
WantedBy=timers.target
UNIT
  systemctl daemon-reload
  systemctl enable --now bench-reaper.timer
fi
if [ "$byhand" = 0 ]; then
  echo "install-reaper: server ${id:-?} deletes itself at epoch $deadline (created $created, $hours h less 10 min)"
else
  echo "install-reaper: a timer is armed for epoch $deadline, but the delete is not proved to work: the server may never delete itself" >&2
fi
if [ "${#problems[@]}" != 0 ]; then
  printf 'install-reaper: %s\n' "${problems[@]}" >&2
  [ "$byhand" = 0 ] || echo "install-reaper: DELETE THIS SERVER BY HAND NOW: its own deletion cannot be relied on" >&2
  exit 1
fi
