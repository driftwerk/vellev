#!/usr/bin/env bash
# After the run: that the server, its disks and its address are really gone
# (DW-638), asked of the cloud API, not assumed from a delete. Run from
# somewhere that is not the server, with a read token in READ_TOKEN_FILE.
#   verify-gone.sh SERVER_ID LABEL [KIND/ID ...]  (the ids armed.sh recorded, from
#                                        WORK/resources.txt: each must be not found too)
#   verify-gone.sh SERVER_ID LABEL      LABEL as key=value, the one the server,
#                                        volumes and addresses were made with
# Exits 0 only if the server is not found and no server, volume, primary IP
# or floating IP carries the label. An API that does not answer is not "gone".
set -uo pipefail
id="${1:?server id, or probe}"
label="${2:-}"
[ "$id" = probe ] || : "${2:?label key=value}"
api="${API:-https://api.hetzner.cloud/v1}"
curl_bin="${CURL:-curl}"
token_file="${READ_TOKEN_FILE:-$HOME/.config/bench/read-token}"
token="$(cat "$token_file" 2> /dev/null || true)"
[ -n "$token" ] || { echo "verify-gone: no token in $token_file" >&2; exit 2; }
# The token goes to curl in a file, not on a command line.
header="$(mktemp)"; trap 'rm -f "$header"' EXIT
chmod 600 "$header"; printf 'Authorization: Bearer %s\n' "$token" > "$header"; unset token
ask() { "$curl_bin" -sS --max-time 30 -H "@$header" "$api/$1"; }
# verify-gone.sh probe SERVER_ID, BEFORE the run: a token of another project
# would answer "not found" to everything, so first see the live server with it.
if [ "$id" = probe ]; then
  id="${2:?server id}"
  body="$(ask "servers/$id")" || { echo "verify-gone: the API did not answer" >&2; exit 2; }
  python3 -I -c 'import json,sys; d=json.loads(sys.stdin.read()); sys.exit(0 if d.get("server",{}).get("id")==int(sys.argv[1]) else 1)' "$id" <<< "$body" 2> /dev/null \
    && { echo "probe: this token sees server $id"; exit 0; }
  echo "probe: this token cannot see server $id: it is not for this project" >&2; exit 1
fi
failed=0
shift 2
# What the run recorded before it started, by id: a resource that was never
# labelled is still caught. A token for the wrong project answers "not found"
# to everything, so one thing must be found first: the project's server list
# must answer with a list (a token that cannot see the project is refused).
ask "servers" | python3 -I -c 'import json,sys; json.loads(sys.stdin.read())["servers"]' 2> /dev/null \
  || { echo "verify-gone: this token cannot list the project's servers" >&2; exit 2; }
for ref in "$@"; do
  case "$ref" in
    servers/* | volumes/* | primary_ips/* | floating_ips/*) ;;
    *) echo "verify-gone: not a KIND/ID: $ref" >&2; exit 2 ;;
  esac
  body="$(ask "$ref")" || { echo "verify-gone: the API did not answer for $ref" >&2; exit 2; }
  if python3 -I -c 'import json,sys; d=json.loads(sys.stdin.read()); sys.exit(0 if d.get("error",{}).get("code")=="not_found" else 1)' <<< "$body" 2> /dev/null; then
    echo "$ref: not found"
  else
    echo "$ref still exists, or the answer was not 'not found'"
    failed=1
  fi
done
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
