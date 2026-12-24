#!/usr/bin/env bash
# A stand-in for curl and the cloud API in tests: state in API_DIR files.
#   server.json            the server (absent: 404)       servers.json, volumes.json,
#   volumes_label.json, primary_ips_label.json, floating_ips_label.json   the lists
#   FAIL_FIRST_DELETE=1    the first DELETE of the server answers 500
# Records every call (never the contents of an @header file) in $API_DIR/calls.
set -uo pipefail
args=("$@")
url=""; method=GET; out=""; want_code=0
for ((i = 0; i < ${#args[@]}; i++)); do
  case "${args[i]}" in
    -X) method="${args[i+1]}" ;;
    -o) out="${args[i+1]}" ;;
    -w) want_code=1 ;;
    http*) url="${args[i]}" ;;
  esac
done
echo "$method $url ${args[*]}" >> "$API_DIR/calls"
if [ -f "$API_DIR/blips" ]; then rm -f "$API_DIR/blips"; exit 7; fi
path="${url#*://}"; path="/${path#*/}"
code=200; body="{}"
reply() { code="$1"; body="$2"; }
case "$method $path" in
  "GET /hetzner/v1/metadata/instance-id") [ -f "$API_DIR/metadata-down" ] && reply 503 down || body="4242" ;;
  "GET /hetzner/v1/userdata") [ -f "$API_DIR/userdata-down" ] && reply 503 "down" || body="$(cat "$API_DIR/userdata" 2> /dev/null || echo "#cloud-config")" ;;
  "GET /v1/servers/4242")
    if [ -f "$API_DIR/server.json" ]; then body="$(cat "$API_DIR/server.json")"; else reply 404 '{"error":{"code":"not_found"}}'; fi ;;
  "PUT /v1/servers/4242")
    [ -f "$API_DIR/readonly" ] && reply 403 '{"error":{"code":"forbidden"}}' || body='{"server":{}}' ;;
  "DELETE /v1/servers/4242")
    n=$(grep -c "^DELETE .*servers/4242" "$API_DIR/calls")
    if [ "${FAIL_FIRST_DELETE:-0}" = 1 ] && [ "$n" -eq 1 ]; then reply 500 '{"error":{"code":"server_error"}}'
    elif [ -f "$API_DIR/protected" ]; then reply 422 '{"error":{"code":"protected"}}'
    else rm -f "$API_DIR/server.json"; body='{"action":{}}'; fi ;;
  "GET /v1/servers") body="$(cat "$API_DIR/servers.json" 2> /dev/null || echo '{"servers":[]}')" ;;
  "GET /v1/primary_ips") body="$(cat "$API_DIR/primary_ips.json" 2> /dev/null || echo '{"primary_ips":[]}')" ;;
  "GET /v1/floating_ips") body="$(cat "$API_DIR/floating_ips.json" 2> /dev/null || echo '{"floating_ips":[]}')" ;;
  "GET /v1/volumes") body="$(cat "$API_DIR/volumes.json" 2> /dev/null || echo '{"volumes":[]}')" ;;
  "GET /v1/servers?label_selector="*) body="$(cat "$API_DIR/servers_label.json" 2> /dev/null || echo '{"servers":[]}')" ;;
  "GET /v1/volumes?label_selector="*) body="$(cat "$API_DIR/volumes_label.json" 2> /dev/null || echo '{"volumes":[]}')" ;;
  "GET /v1/primary_ips?label_selector="*) body="$(cat "$API_DIR/primary_ips_label.json" 2> /dev/null || echo '{"primary_ips":[]}')" ;;
  "GET /v1/floating_ips?label_selector="*) body="$(cat "$API_DIR/floating_ips_label.json" 2> /dev/null || echo '{"floating_ips":[]}')" ;;
  "DELETE /v1/volumes/"* | "DELETE /v1/primary_ips/"* | "DELETE /v1/floating_ips/"*) body='{}' ;;
  *) reply 404 '{"error":{"code":"not_found"}}' ;;
esac
if [ -n "$out" ] && [ "$out" != /dev/null ]; then echo "$body" > "$out"; elif [ -z "$out" ] || [ "$out" = /dev/null ]; then [ "$out" = /dev/null ] || echo "$body"; fi
[ "$want_code" = 1 ] && printf '%s' "$code"
[ "$code" -lt 400 ] || { [ "$want_code" = 1 ] && exit 0; exit 22; }
exit 0
