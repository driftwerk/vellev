#!/usr/bin/env bash
# The check that a server, its disks and its address are gone (verify-gone.sh).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
failed=0
fail() { echo "$1" >&2; failed=1; }
# A curl that answers by the path asked: JSON from files named for it.
cat > "$tmp/curl" <<'SH'
#!/usr/bin/env bash
echo "$*" >> "$ANSWERS/../curl.args"
url="${@: -1}"
name="$(echo "$url" | sed 's#.*/v1/##; s#[/?=&]#_#g')"
if [ -f "$ANSWERS/$name" ]; then
  cat "$ANSWERS/$name"
else
  echo "no answer for $name" >&2
  exit 22
fi
SH
chmod +x "$tmp/curl"
answers() {
  rm -rf "$tmp/a"; mkdir -p "$tmp/a"
  echo '{"servers":[]}' > "$tmp/a/servers"
  echo "$1" > "$tmp/a/servers_4242"        # a 404 body, or a server
  echo "$2" > "$tmp/a/servers_label_selector_bench_dw-638"
  echo "$3" > "$tmp/a/volumes_label_selector_bench_dw-638"
  echo "$4" > "$tmp/a/primary_ips_label_selector_bench_dw-638"
  echo "$5" > "$tmp/a/floating_ips_label_selector_bench_dw-638"
}
run() { env CURL="$tmp/curl" ANSWERS="$tmp/a" API=https://api.invalid/v1 READ_TOKEN_FILE="$tmp/token" "$here/verify-gone.sh" 4242 bench=dw-638 2>&1; }
echo tok > "$tmp/token"
answers '{"error":{"code":"not_found"}}' '{"servers":[]}' '{"volumes":[]}' '{"primary_ips":[]}' '{"floating_ips":[]}'
run > "$tmp/out" || fail "a clean account was not accepted: $(cat "$tmp/out")"
grep -q "gone" "$tmp/out" || fail "no word that it is gone"
answers '{"server":{"id":4242,"status":"running"}}' '{"servers":[]}' '{"volumes":[]}' '{"primary_ips":[]}' '{"floating_ips":[]}'
run > "$tmp/out" && fail "a server still there was accepted"
grep -q "server 4242 still exists" "$tmp/out" || fail "the server was not named"
answers '{"error":{"code":"not_found"}}' '{"servers":[{"id":9}]}' '{"volumes":[]}' '{"primary_ips":[]}' '{"floating_ips":[]}'
run > "$tmp/out" && fail "a labelled server was accepted"
answers '{"error":{"code":"not_found"}}' '{"servers":[]}' '{"volumes":[{"id":5}]}' '{"primary_ips":[]}' '{"floating_ips":[]}'
run > "$tmp/out" && fail "a volume left behind was accepted"
grep -q "volumes" "$tmp/out" || fail "the volume was not named"
answers '{"error":{"code":"not_found"}}' '{"servers":[]}' '{"volumes":[]}' '{"primary_ips":[{"id":7}]}' '{"floating_ips":[]}'
run > "$tmp/out" && fail "an address left behind was accepted"
grep -q "primary_ips" "$tmp/out" || fail "the address was not named"
answers '{"error":{"code":"not_found"}}' '{"servers":[]}' '{"volumes":[]}' '{"primary_ips":[]}' '{"floating_ips":[{"id":3}]}'
run > "$tmp/out" && fail "a floating IP left behind was accepted"
grep -q "floating_ips" "$tmp/out" || fail "the floating IP was not named"
# Recorded ids are checked though no label was ever put on them.
answers '{"error":{"code":"not_found"}}' '{"servers":[]}' '{"volumes":[]}' '{"primary_ips":[]}' '{"floating_ips":[]}'
echo '{"volume":{"id":99}}' > "$tmp/a/volumes_99"
env CURL="$tmp/curl" ANSWERS="$tmp/a" API=https://api.invalid/v1 READ_TOKEN_FILE="$tmp/token" "$here/verify-gone.sh" 4242 bench=dw-638 volumes/99 > "$tmp/out" 2>&1 && fail "an unlabelled volume that is still there was accepted"
grep -q "volumes/99 still exists" "$tmp/out" || fail "the recorded volume was not named"
# A token that cannot see the project is not 'gone'.
echo '{"error":{"code":"unauthorized"}}' > "$tmp/a/servers"
run > "$tmp/out" && fail "a token that cannot list servers was taken for gone"
# The project probe: a read token that cannot see the live server is refused.
answers '{"server":{"id":4242,"status":"running"}}' '{"servers":[]}' '{"volumes":[]}' '{"primary_ips":[]}' '{"floating_ips":[]}'
env CURL="$tmp/curl" ANSWERS="$tmp/a" API=https://api.invalid/v1 READ_TOKEN_FILE="$tmp/token" "$here/verify-gone.sh" probe 4242 > "$tmp/out" 2>&1 || fail "the probe refused a token that sees the server"
answers '{"error":{"code":"not_found"}}' '{"servers":[]}' '{"volumes":[]}' '{"primary_ips":[]}' '{"floating_ips":[]}'
env CURL="$tmp/curl" ANSWERS="$tmp/a" API=https://api.invalid/v1 READ_TOKEN_FILE="$tmp/token" "$here/verify-gone.sh" probe 4242 > "$tmp/out" 2>&1 && fail "the probe accepted a token that cannot see the server"
# The token is not in a command line.
grep -q "Bearer" "$tmp/curl.args" 2> /dev/null && fail "the token reached a command line"
# An API that does not answer is not "gone".
rm -rf "$tmp/a"; mkdir "$tmp/a"
run > "$tmp/out" && fail "no answer from the API was taken for gone"
exit "$failed"
