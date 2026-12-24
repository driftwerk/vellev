#!/bin/bash
# atpeak.sh IMAGE : who holds the heap at the peak of one refused request, by kind of body.
set -u
here=$(dirname "$(readlink -f "$0")")
image=$1
. "$here/node.sh"
embedder
sudo apt-get update -qq && sudo apt-get install -y -qq libjemalloc-dev binutils >/dev/null
failed=0
for kind in deletes supplied made longtext; do
  node "$image" "peak_$kind" -e SCRATCH_PEAK=1 -e _RJEM_MALLOC_CONF=prof:true,lg_prof_sample:17 || exit 1
  timeout 700 python3 -I -u "$here/parse.py" $kind nope 2>&1 | tee -a "$here/parse.out"
  docker logs node > "$here/$kind.node.log" 2>&1
  docker run --rm -u 0 -v data:/data --entrypoint cat "$image" /data/prof/peak.heap > "$here/$kind.heap" || failed=1
  [ -x "$RUNNER_TEMP/vellev" ] || docker cp node:/usr/local/bin/vellev "$RUNNER_TEMP/vellev"
  jeprof --collapsed "$RUNNER_TEMP/vellev" "$here/$kind.heap" > "$here/$kind.collapsed" 2>/dev/null
  timeout 900 python3 -I "$here/sym.py" "$RUNNER_TEMP/vellev" "$here/$kind.heap" "$here/$kind.collapsed" $kind | tee "$here/$kind.held" || failed=1
done
[ -z "${GITHUB_STEP_SUMMARY:-}" ] || printf '```\n%s\n```\n' "$(cat "$here"/parse.out "$here"/*.held)" >> "$GITHUB_STEP_SUMMARY"
exit $failed
