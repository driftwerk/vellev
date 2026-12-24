#!/usr/bin/env bash
# After the run: that the server, its disks and its address are really gone
# (DW-638), asked of the cloud API, not assumed from a delete. Run from
# somewhere that is not the server, with a read token in TOKEN_FILE.
#   verify-gone.sh SERVER_ID LABEL      LABEL as key=value, the one the server,
#                                        volumes and addresses were made with
# Exits 0 only if the server is not found and no server, volume, primary IP
# or floating IP carries the label. An API that does not answer is not "gone".
set -uo pipefail
id="${1:?server id}"
label="${2:?label key=value}"
api="${API:-https://api.hetzner.cloud/v1}"
curl_bin="${CURL:-curl}"
token_file="${TOKEN_FILE:-$HOME/.config/bench/read-token}"
token="$(cat "$token_file" 2> /dev/null || true)"
[ -n "$token" ] || { echo "verify-gone: no token in $token_file" >&2; exit 2; }
ask() { "$curl_bin" -sS --max-time 30 -H "Authorization: Bearer $token" "$api/$1"; }
failed=0
body="$(ask "servers/$id")" || { echo "verify-gone: the API did not answer" >&2; exit 2; }
if python3 -I -c 'import json,sys; d=json.loads(sys.stdin.read()); sys.exit(0 if d.get("error",{}).get("code")=="not_found" else 1)' <<< "$body" 2> /dev/null; then
  echo "server $id: not found"
else
  echo "server $id still exists, or the answer was not 'not found': $(echo "$body" | head -c 200)"
  failed=1
fi
for kind in servers volumes primary_ips floating_ips; do
  body="$(ask "$kind?label_selector=$label")" || { echo "verify-gone: the API did not answer for $kind" >&2; exit 2; }
  count="$(python3 -I -c 'import json,sys; d=json.loads(sys.stdin.read()); print(len(d[sys.argv[1]]))' "$kind" <<< "$body" 2> /dev/null || echo bad)"
  if [ "$count" = 0 ]; then
    echo "$kind with $label: none"
  else
    echo "$kind with $label: $count left ($kind)"
    failed=1
  fi
done
[ "$failed" = 0 ] && echo "everything is gone"
exit "$failed"
