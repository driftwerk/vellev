#!/bin/bash
# decay.sh IMAGE CONF : one sender of large writes under a purge setting.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1 conf=$2
. "$here/node.sh"
embedder
node "$image" decay -e "_RJEM_MALLOC_CONF=$conf" || exit 1
SENDERS=1 OUTAGE=150 timeout 700 python3 -u "$here/outage.py" http://127.0.0.1:58152 http://127.0.0.1:58153 http://127.0.0.1:58154 node supplied "$image" healthy > "$here/decay.out" 2>&1 || echo "the case failed or cannot be used"
grep -v "^ROW" "$here/decay.out"
docker logs node > "$here/decay.node.log" 2>&1
grep -q "^NODE\|^OUTAGE [PL]" "$here/decay.out" && ! grep -q "OUTAGE VOID" "$here/decay.out"
