#!/usr/bin/env bash
# DW-638: one engine, alone, on a server of the size it is given, at a scale
# made from the 1M fixture. Never on a server that anything else uses and
# never with a login that anything else uses. Environment:
#
#   ENGINE      vellev or weaviate: one, never both
#   SOURCE      the unpacked 1M fixture (text/, vectors/, truth/)
#   ROWS        rows of it to use as the source
#   COPIES      copies of it (1 is the source and its published truth)
#   WORK        where the scaled fixture, the engine's data and the results go
#   COMMIT      the full hash this checkout must be at
#   DEST        where results are copied while the run goes, as rsync takes it,
#               on a host that is not this server (ship.sh); without it no run
#
# A run starts only on a server that will delete itself in time (armed.sh:
# install-reaper.sh at creation, from budget.sh's hours); its results are
# copied off every 30 s and once more when it ends, however it ends; a settle
# that takes over 1.8 h stops it. That the server, its disks and its address
# are gone afterwards is checked from elsewhere: verify-gone.sh.
#   IMAGE_TAR   (vellev) the image scale.yml's "Vellev image" job built, zstd-compressed docker save
#   BUILT_SHA256 (vellev) the sha256 that job recorded for /usr/local/bin/vellev
#   SERVER_CPUS, SERVER_MEMORY_MB   the server's size; its own by default
#   DRY_RUN=1   print the plan, run nothing
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"

: "${ENGINE:?ENGINE}" "${SOURCE:?SOURCE}" "${ROWS:?ROWS}" "${COPIES:?COPIES}" "${WORK:?WORK}" "${COMMIT:?COMMIT}"
case "$ENGINE" in
  vellev | weaviate) ;;
  *) echo "run.sh: ENGINE is vellev or weaviate, one at a time, not '$ENGINE'" >&2; exit 2 ;;
esac
if ! [[ "$COMMIT" =~ ^[0-9a-f]{40}$ ]]; then
  echo "run.sh: COMMIT must be a full hash" >&2
  exit 2
fi
if [ "$ENGINE" = vellev ]; then
  : "${IMAGE_TAR:?IMAGE_TAR}" "${BUILT_SHA256:?BUILT_SHA256}"
fi
# Results must go to ANOTHER host: a path here, or this machine under its own
# name, would be deleted with the server and "shipped" would mean nothing. (That
# nothing else depends on the host is for the owner to guarantee.)
: "${DEST:?DEST: somewhere off this server to copy the results to}"
case "$DEST" in
  [!/]*:*) [[ "${DEST%%:*}" != */* ]] || { echo "run.sh: DEST ($DEST) must be on another host, as host:path (a path with a colon is still a local path)" >&2; exit 2; } ;;
  *) echo "run.sh: DEST ($DEST) must be on another host, as host:path" >&2; exit 2 ;;
esac
case "${DEST%%:*}" in
  localhost | 127.* | ::1 | "$(hostname)" | "$(hostname -f 2> /dev/null || echo -)" | *@localhost | *@127.* | *@"$(hostname)")
    echo "run.sh: DEST ($DEST) must be on another host, not this one" >&2; exit 2 ;;
esac

cpus="${SERVER_CPUS:-$(nproc)}"
mem="${SERVER_MEMORY_MB:-$(awk '/MemTotal/ { print int($2 / 1024) }' /proc/meminfo)}"
# A server too small stops the script here: sizes.sh's failure is not
# hidden inside the here-string of a `read`.
sized="$("$here/sizes.sh" "$cpus" "$mem")"
read -r w_cpuset w_cpus w_memory w_client <<< "$sized"
engine_cpuset="${w_cpuset#*=}" engine_cpus="${w_cpus#*=}" memory_mb="${w_memory#*=}" client_cpuset="${w_client#*=}"

weaviate="$(sed -n 's/^  WEAVIATE_IMAGE: //p' "$root/.github/workflows/scale.yml")"
postgres="$(sed -n 's/^  POSTGRES_IMAGE: //p' "$root/.github/workflows/scale.yml")"

run() {
  if [ "${DRY_RUN:-}" = 1 ]; then
    echo "+ $*"
  else
    echo "+ $*" >&2
    "$@"
  fi
}
# A command line with a pipe or a test in it, as one string.
sh() {
  if [ "${DRY_RUN:-}" = 1 ]; then
    echo "+ $1"
  else
    echo "+ $1" >&2
    bash -o pipefail -c "$1" || {
      status=$?
      echo "run.sh: failed: $1" >&2
      exit "$status"
    }
  fi
}

# A word quoted for the shell that `sh` hands it to.
q() { printf '%q' "$1"; }

# The server deletes itself before the money is spent, or nothing starts.
sh "$(q "$here")/armed.sh"
# The program under test is the commit asked for, from a checkout nobody
# has touched: looked at before anything is written into the checkout (a WORK
# directory inside it would otherwise make it dirty).
# Tracked files unchanged, and no untracked file among what the build reads.
sh "test -z \"\$(git -C $(q "$root") status --porcelain --untracked-files=no)\" && test -z \"\$(git -C $(q "$root") status --porcelain --untracked-files=normal -- .cargo Cargo.toml Cargo.lock rust-toolchain.toml crates scripts Dockerfile .github)\""
sh "test \"\$(git -C $(q "$root") rev-parse HEAD)\" = $COMMIT"

# Results leave as they are made, and once more however the run ends; DEST
# must take a file now, not turn out not to after hours.
sh "$(q "$here")/ship.sh check $(q "$DEST")"
sh "mkdir -p $(q "$WORK")"
[ "${DRY_RUN:-}" = 1 ] || "$here/armed.sh" | grep "^resources: " > "$WORK/resources.txt"
[ "${DRY_RUN:-}" = 1 ] || { echo "run.sh: started $(date -u +%FT%TZ) commit $COMMIT engine $ENGINE" >> "$WORK/run.log"; cat "$WORK/resources.txt" >> "$WORK/run.log" 2>/dev/null || true; }
if [ "${DRY_RUN:-}" = 1 ]; then
  echo "+ $here/ship.sh loop $WORK $DEST &"
  echo "+ trap: $here/ship.sh once $WORK $DEST, then reaper.sh now unless KEEP_SERVER=1"
else
  setsid "$here/ship.sh" loop "$WORK" "$DEST" &
  shipper=$!
  # However it ends: stop the loop, copy the last time (the run's own exit
  # status is kept), and, the figures being safe, delete the server: it is
  # paid by the hour and idle. Only if the last copy worked: otherwise it
  # stays for its deadline, and the figures can still be fetched.
  finish() {
    local status=$?
    trap - EXIT
    kill -- "-$shipper" 2> /dev/null || kill "$shipper" 2> /dev/null || true
    if "$here/ship.sh" once "$WORK" "$DEST"; then
      [ "${KEEP_SERVER:-}" = 1 ] || "$here/reaper.sh" now || echo "run.sh: the server did not delete itself; its timer will" >&2
    else
      echo "run.sh: the results are NOT off the server; it stays until its deadline" >&2
    fi
    exit "$status"
  }
  trap finish EXIT
fi

if [ "$ENGINE" = vellev ]; then
  sh "zstd -dc $(q "$IMAGE_TAR") | docker load"
  sh "test \"\$(docker run --rm --entrypoint sha256sum vellev:bench /usr/local/bin/vellev | cut -d' ' -f1)\" = $(q "$BUILT_SHA256")"
fi
run cargo build --release --locked -p vellev-bench --manifest-path "$root/Cargo.toml"

fixture="$SOURCE"
total="$ROWS"
# The source as it is has the truth published for its size: the full one, or
# the first 100,000 rows'; no other slice has one.
case "$ROWS" in
  1000000) truth="$SOURCE/truth/truth.jsonl" ;;
  100000) truth="$SOURCE/truth/truth-100000.jsonl" ;;
  *) truth="" ;;
esac
if [ -z "$truth" ] && [ "$COPIES" = 1 ]; then
  echo "run.sh: no truth is published for $ROWS rows: use 100000 or 1000000, or COPIES above 1 (its truth is computed)" >&2
  exit 2
fi
if [ "$COPIES" != 1 ]; then
  run python3 "$root/scripts/bench-fixture/scale.py" "$SOURCE" "$WORK/scaled" --copies "$COPIES" --rows "$ROWS"
  run python3 "$root/scripts/bench-fixture/truth.py" "$WORK/scaled/text" "$WORK/scaled/vectors" "$WORK/scaled/truth"
  fixture="$WORK/scaled"
  truth="$WORK/scaled/truth/truth.jsonl"
  total=$(( ROWS * COPIES ))
fi

sh "taskset -c $client_cpuset $(q "$root")/target/release/vellev-bench --fixture $(q "$fixture") --truth $(q "$truth") --rows $total \
  --out $(q "$WORK")/results --data $(q "$WORK")/engines --vellev-image vellev:bench --weaviate-image $weaviate --postgres-image $postgres \
  --cpuset $engine_cpuset --cpus $engine_cpus --memory-mb $memory_mb \
  --settle-within-secs 6480 --vellev-commit $COMMIT --only $ENGINE --matched-only --disk-report --limits 10 2>&1 | tee -a $(q "$WORK")/run.log"
echo "after the server is gone, from another machine: $here/verify-gone.sh SERVER_ID LABEL"
