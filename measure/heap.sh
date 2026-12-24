#!/bin/bash
# heap.sh IMAGE : one sender until about 300,000 rows, then quiet; what holds the heap.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1
. "$here/node.sh"
embedder
node "$image" heap -e SCRATCH_PROF=1 -e _RJEM_MALLOC_CONF=prof:true,lg_prof_sample:19 || exit 1
SENDERS=1 OUTAGE=150 STOP_WRITES=46 timeout 700 python3 -u "$here/outage.py" http://127.0.0.1:58152 http://127.0.0.1:58153 http://127.0.0.1:58154 node supplied "$image" healthy > "$here/heap.out" 2>&1 || echo "the case failed or cannot be used"
grep -v "^ROW" "$here/heap.out"
docker logs node > "$here/heap.node.log" 2>&1
mkdir -p "$here/prof"
docker run --rm -u 0 -v data:/data --entrypoint tar "$image" -C /data/prof -cf - . | tar -C "$here/prof" -xf -
docker cp node:/usr/local/bin/vellev "$RUNNER_TEMP/vellev"
sudo apt-get update -qq && sudo apt-get install -y -qq libjemalloc-dev binutils >/dev/null
python3 -I - "$here" <<'PY' > "$here/picked"
import os, re, sys
here = sys.argv[1]
said = open(here + "/heap.out").read()
began = float(re.search(r"LOAD BEGAN ([\d.]+)", said).group(1))
stopped = re.search(r"WRITES STOPPED ([\d.]+)", said)
stopped = float(stopped.group(1)) if stopped else began + 75
have = sorted(int(f[:-5]) for f in os.listdir(here + "/prof") if f.endswith(".heap"))
for label, at in (("early", began + 30), ("stopped", stopped - 3), ("quiet", began + 140)):
    print(label, min(have, key=lambda t: abs(t - at)))
PY
cat "$here/picked"
while read -r label at; do
  timeout 900 jeprof --collapsed "$RUNNER_TEMP/vellev" "$here/prof/$at.heap" > "$here/$label.collapsed" 2>/dev/null
  echo "$label: $(wc -l < "$here/$label.collapsed") stacks, $(awk '{s+=$NF} END {print int(s/1048576)}' "$here/$label.collapsed") MiB"
done < "$here/picked"
test -s "$here/quiet.collapsed"
