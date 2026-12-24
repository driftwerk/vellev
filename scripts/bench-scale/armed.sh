#!/usr/bin/env bash
# Whether this server will delete itself in time, and the project is this run's
# alone (DW-638); run.sh refuses to start unless it is. Checks, against the
# files install-reaper.sh wrote and the API as it is now:
#   the timer is running, the token and the deadline are there;
#   the deadline has not passed, is within budget.sh's hours of creation, and
#   leaves NEED_HOURS (4) for the run;
#   the project holds no server but this one, no volume or floating address,
#   and no primary address without auto_delete: the token can delete anything in its project, so the project
#   must be one made for this test alone. An API that does not answer is a no.
#   BENCH_DIR CURL API SYSTEMCTL NOW NEED_HOURS
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
dir="${BENCH_DIR:-/etc/bench}"
curl_bin="${CURL:-curl}"
api="${API:-https://api.hetzner.cloud/v1}"
systemctl_bin="${SYSTEMCTL:-systemctl}"
now="${NOW:-$(date +%s)}"
need="${NEED_HOURS:-4}"
no() { echo "armed.sh: $*" >&2; exit 1; }
[ ! -s "$dir/refused" ] || no "the install was refused: $(head -c 300 "$dir/refused")"
for file in token auth-header server-id created-epoch deadline-epoch label; do
  [ -s "$dir/$file" ] || no "no $file in $dir: the server was not armed, or cannot delete itself"
done
[ "$("$systemctl_bin" is-active bench-reaper.timer 2> /dev/null || true)" = active ] || no "bench-reaper.timer is not active"
created="$(cat "$dir/created-epoch")"
deadline="$(cat "$dir/deadline-epoch")"
[ "$now" -lt "$deadline" ] || no "this server is past its deadline"
allowed="$("$here/budget.sh")"
awk -v c="$created" -v d="$deadline" -v a="$allowed" 'BEGIN { exit !((d - c) / 3600 > a) }' \
  && no "the deadline is $(awk -v c="$created" -v d="$deadline" 'BEGIN { printf "%.2f", (d - c) / 3600 }') h after creation, over the budget of $allowed h"
awk -v n="$now" -v d="$deadline" -v need="$need" 'BEGIN { exit !((d - n) / 3600 < need) }' \
  && no "only $(awk -v n="$now" -v d="$deadline" 'BEGIN { printf "%.2f", (d - n) / 3600 }') h left before the deadline, the run needs $need"
# The token must never be in the server's user-data (readable from the
# metadata service, and kept by cloud-init on disk): it goes to a root-only
# file over ssh, not in the cloud-init the server was made with.
metadata="${METADATA:-http://169.254.169.254/hetzner/v1/metadata}"
udcode="$("$curl_bin" -sS --max-time 10 -o "$dir/.userdata" -w '%{http_code}' "${metadata%/metadata}/userdata" 2> /dev/null)" || udcode=000
[[ "$udcode" =~ ^2 || "$udcode" = 404 ]] || { rm -f "$dir/.userdata"; no "the user-data could not be read (status $udcode): the token cannot be shown to be absent from it"; }
userdata="$(cat "$dir/.userdata" 2> /dev/null || true)"; rm -f "$dir/.userdata"
if [ -n "$userdata" ] && grep -qF -- "$(cat "$dir/token")" <<< "$userdata"; then
  no "the token is in this server's user-data: destroy this server and make it again with the token sent over ssh"
fi
header="@$dir/auth-header"
id="$(cat "$dir/server-id")"
servers="$("$curl_bin" -fsS --max-time 20 -H "$header" "$api/servers" 2> /dev/null)" || no "the API did not answer: the project cannot be checked"
volumes="$("$curl_bin" -fsS --max-time 20 -H "$header" "$api/volumes" 2> /dev/null)" || no "the API did not answer: the project cannot be checked"
floating="$("$curl_bin" -fsS --max-time 20 -H "$header" "$api/floating_ips" 2> /dev/null)" || no "the API did not answer: the project cannot be checked"
primary="$("$curl_bin" -fsS --max-time 20 -H "$header" "$api/primary_ips" 2> /dev/null)" || no "the API did not answer: the project cannot be checked"
others="$(python3 -I -c '
import json, sys
mine = sys.argv[1]
print(",".join(str(s["id"]) for s in json.loads(sys.stdin.read())["servers"] if str(s["id"]) != mine))
' "$id" <<< "$servers")" || no "the API's server list could not be read"
[ -z "$others" ] || no "other server(s) in this project: $others: it must be made for this test alone"
# The reaper runs on the server it deletes, so it cannot clean up after it:
# the test uses the server's own disk and no volume or floating address at
# all (labelled or not), and a primary address only if it goes with the server.
strange="$(python3 -I -c '
import json, sys
vol, flo, pri = (json.loads(x) for x in sys.argv[1:4])
out = ["volume " + str(v["id"]) for v in vol["volumes"]]
out += ["floating_ip " + str(f["id"]) for f in flo["floating_ips"]]
out += ["primary_ip " + str(p["id"]) for p in pri["primary_ips"] if not p.get("auto_delete") or str(p.get("assignee_id")) != sys.argv[4]]
print(",".join(out))
' "$volumes" "$floating" "$primary" "$id")" || no "the API's lists could not be read"
[ -z "$strange" ] || no "$strange: the test needs no volume or floating address, and a primary address only with auto_delete and on this server: the project must be made for this test alone"
ids="servers/$id $(python3 -I -c '
import json, sys
print(" ".join("primary_ips/" + str(x["id"]) for x in json.loads(sys.stdin.read())["primary_ips"]))
' <<< "$primary")"
echo "resources: $ids"
echo "armed.sh: server $id deletes itself at epoch $deadline, $(awk -v n="$now" -v d="$deadline" 'BEGIN { printf "%.1f", (d - n) / 3600 }') h from now (budget $allowed h); the project is this run's alone"
