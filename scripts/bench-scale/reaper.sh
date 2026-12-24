#!/usr/bin/env bash
# Delete this server, and what the run labelled, once its deadline has passed
# (DW-638): reaper.sh tick (the systemd timer, every minute: nothing before the
# deadline) or reaper.sh now (the run has finished and shipped its results).
# It uses the server id and the deadline fixed at install, needs neither the
# devbox nor the session that started the run, and goes on until the API says
# the server is gone. Status codes are logged, never the token.
#   BENCH_DIR CURL API RETRY_SECONDS (10) POLL_SECONDS (10) NOW (epoch)
set -uo pipefail
mode="${1:-tick}"
dir="${BENCH_DIR:-/etc/bench}"
curl_bin="${CURL:-curl}"
api="${API:-https://api.hetzner.cloud/v1}"
retry="${RETRY_SECONDS:-10}"
poll="${POLL_SECONDS:-10}"
now="${NOW:-$(date +%s)}"
for file in auth-header server-id deadline-epoch label; do
  [ -s "$dir/$file" ] || { echo "reaper: no $file in $dir: not armed" >&2; exit 2; }
done
header="@$dir/auth-header"
id="$(cat "$dir/server-id")"
label="$(cat "$dir/label")"
case "$mode" in
  tick) [ "$now" -ge "$(cat "$dir/deadline-epoch")" ] || exit 0 ;;
  now) ;;
  *) echo "reaper: tick or now" >&2; exit 2 ;;
esac
body="$(mktemp)"
trap 'rm -f "$body"' EXIT
call() { # METHOD PATH -> status on stdout, body in $body
  "$curl_bin" -sS --max-time 30 -o "$body" -w '%{http_code}' -X "$1" -H "$header" "$api/$2" 2> /dev/null || echo 000
}
echo "reaper: deadline reached ($mode): deleting server $id"
until false; do
  code="$(call DELETE "servers/$id")"
  echo "reaper: DELETE servers/$id -> $code $(head -c 200 "$body" 2> /dev/null)"
  if [[ "$code" =~ ^2 ]] || [ "$code" = 404 ]; then
    for _ in $(seq 1 60); do
      code="$(call GET "servers/$id")"
      [ "$code" = 404 ] && break 2
      echo "reaper: server $id still there ($code)"
      sleep "$poll"
    done
  fi
  sleep "$retry"
done
echo "reaper: server $id is gone"
for kind in volumes primary_ips floating_ips; do
  code="$(call GET "$kind?label_selector=$label")"
  [[ "$code" =~ ^2 ]] || { echo "reaper: listing $kind -> $code" >&2; continue; }
  for item in $(python3 -I -c 'import json,sys; print(" ".join(str(x["id"]) for x in json.loads(sys.stdin.read())[sys.argv[1]]))' "$kind" < "$body"); do
    code="$(call DELETE "$kind/$item")"
    echo "reaper: DELETE $kind/$item -> $code"
  done
done
echo "reaper: done"
