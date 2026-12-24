#!/usr/bin/env bash
# Delete the server this runs on, through the cloud API, and go on trying
# until it is gone (DW-638). Started by a systemd timer set when the server
# was made (install-reaper.sh), so it needs neither the devbox nor the
# session that started the run. The token is the project's own and lives in
# TOKEN_FILE alone: it is never printed or put in an argument list a log shows
# beyond curl's header (use a project token that can only touch this project).
#   TOKEN_FILE  /etc/bench/token
#   API         https://api.hetzner.cloud/v1
#   METADATA    http://169.254.169.254/hetzner/v1/metadata
#   CURL        curl
#   RETRY_SECONDS  30
set -uo pipefail
token_file="${TOKEN_FILE:-/etc/bench/token}"
api="${API:-https://api.hetzner.cloud/v1}"
metadata="${METADATA:-http://169.254.169.254/hetzner/v1/metadata}"
curl_bin="${CURL:-curl}"
retry="${RETRY_SECONDS:-30}"
if [ ! -s "$token_file" ]; then
  echo "reaper: no token in $token_file" >&2
  exit 2
fi
token="$(cat "$token_file")"
id=""
until [ -n "$id" ]; do
  id="$("$curl_bin" -fsS --max-time 10 "$metadata/instance-id" 2> /dev/null || true)"
  [ -n "$id" ] || sleep "$retry"
done
echo "reaper: deleting server $id"
until "$curl_bin" -fsS --max-time 30 -X DELETE "$api/servers/$id" -H "Authorization: Bearer $token" > /dev/null 2>&1; do
  echo "reaper: delete of $id failed, trying again in ${retry}s" >&2
  sleep "$retry"
done
echo "reaper: delete of $id accepted"
