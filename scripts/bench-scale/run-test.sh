#!/usr/bin/env bash
# run.sh's plan, as DRY_RUN=1 prints it, on a server of 32 CPUs and 128 GB.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
failed=0
fail() { echo "$1" >&2; failed=1; }
# `refused REASON SCRIPT ENV...`: run.sh really exits non-zero and says REASON on stderr.
refused() {
  local reason="$1" script="$2" err
  shift 2
  if err="$(env "$@" "$script" 2>&1 > /dev/null)"; then
    echo "run.sh went on where it should say: $reason" >&2
    failed=1
  elif ! grep -qF -- "$reason" <<< "$err"; then
    echo "run.sh stopped, but not with: $reason (it said: $err)" >&2
    failed=1
  fi
}
# `stopped_at FRAGMENT SCRIPT ENV...`: run.sh exits non-zero with its own
# "run.sh: failed:" line for the command containing FRAGMENT (the echoed `+ command`
# line alone would be there whether or not the command failed), and goes no further.
stopped_at() {
  local fragment="$1" script="$2" err
  shift 2
  if err="$(env "$@" "$script" 2>&1 > /dev/null)"; then
    echo "run.sh went on where it should fail at: $fragment" >&2
    failed=1
  elif ! grep -E "^run\.sh: failed: .*$fragment" <<< "$err" > /dev/null; then
    echo "run.sh did not fail at: $fragment (it said: $err)" >&2
    failed=1
  elif grep -qF "+ cargo build" <<< "$err"; then
    echo "run.sh went past: $fragment" >&2
    failed=1
  fi
}
must() {
  if ! grep -qF -- "$1" "$tmp/plan"; then
    echo "the plan lacks: $1" >&2
    failed=1
  fi
}
mustnot() {
  if grep -qF -- "$1" "$tmp/plan"; then
    echo "the plan has: $1" >&2
    failed=1
  fi
}
env DRY_RUN=1 SERVER_CPUS=32 SERVER_MEMORY_MB=128000 ENGINE=vellev SOURCE=/src ROWS=1000000 COPIES=10 \
  WORK=/work DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567 IMAGE_TAR=/img.tar.zst BUILT_SHA256=aa \
  "$here/run.sh" > "$tmp/plan"
must "scale.py /src /work/scaled --copies 10 --rows 1000000"
must "truth.py /work/scaled/text /work/scaled/vectors /work/scaled/truth"
must "--rows 10000000"
must "--only vellev --matched-only --disk-report --limits 10"
must "--cpuset 0-2 --cpus 3 --memory-mb 95232"
must "taskset -c 3-31"
must "--vellev-commit 0123456789abcdef0123456789abcdef01234567"
must "/armed.sh"
must "/ship.sh loop /work bench@keep.invalid:/keep/run1"
must "/ship.sh once /work bench@keep.invalid:/keep/run1"
must "--settle-within-secs 6480"
must "verify-gone.sh"
must "mkdir -p /work"
must "git -C"
must "status --porcelain"
must "rev-parse HEAD)\" = 0123456789abcdef0123456789abcdef01234567"
must "/usr/local/bin/vellev | cut -d' ' -f1)\" = aa"
must "zstd -dc /img.tar.zst | docker load"
# One engine at a time: never both.
mustnot "--only weaviate"
env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=2 \
  WORK=/work DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > "$tmp/plan"
must "--only weaviate"
must "--memory-mb 47104"
mustnot "--only vellev"
mustnot "IMAGE_TAR"
# The truth that goes with the rows: the published slice, never the full one for fewer rows.
env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=100000 COPIES=1 \
  WORK=/work DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > "$tmp/plan"
must "--truth /src/truth/truth-100000.jsonl"
env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 \
  WORK=/work DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > "$tmp/plan"
must "--truth /src/truth/truth.jsonl"
refused "no truth is published for 500000 rows" "$here/run.sh" DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate \
  SOURCE=/src ROWS=500000 COPIES=1 WORK=/work DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567
# No place to copy the results to, no run: they would die with the server.
refused "DEST" "$here/run.sh" DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate \
  SOURCE=/src ROWS=1000000 COPIES=2 WORK=/work COMMIT=0123456789abcdef0123456789abcdef01234567
# An armed server, as armed.sh sees one.
printf '#!/usr/bin/env bash\necho active\n' > "$tmp/systemctl"
chmod +x "$tmp/systemctl"
now=1800000000
mkdir -p "$tmp/api" "$tmp/bench"
echo '{"server":{"id":4242}}' > "$tmp/api/server.json"
echo '{"servers":[{"id":4242}]}' > "$tmp/api/servers.json"
for f in token auth-header; do echo secret > "$tmp/bench/$f"; done
echo 4242 > "$tmp/bench/server-id"; echo bench=dw-638 > "$tmp/bench/label"
echo $((now - 600)) > "$tmp/bench/created-epoch"; echo $((now - 600 + 6 * 3600 - 600)) > "$tmp/bench/deadline-epoch"
armed=(RSYNC=true SYSTEMCTL="$tmp/systemctl" BENCH_DIR="$tmp/bench" CURL="$here/fake-api.sh" API_DIR="$tmp/api" API=https://api.invalid/v1 NOW="$now")
# A server that will not delete itself in time is not run on.
refused "armed.sh: no token" "$here/run.sh" "${armed[@]}" BENCH_DIR="$tmp/nobench" \
  SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=2 WORK="$tmp/w2" \
  DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567
# A DEST on this very machine is no place to keep results from a server that will be deleted.
for d in /keep/run1 out/run:1 ./a:b localhost:/keep/run1 bench@localhost:/keep/run1 127.0.0.1:/keep/run1 "$(hostname):/keep/run1"; do
  refused "must be on another host" "$here/run.sh" "${armed[@]}" DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 \
    WORK="$tmp/w6" DEST="$d" COMMIT=0123456789abcdef0123456789abcdef01234567
done
# A server that stops here, before the build.
# A server too small for the pinning stops the script before anything is planned.
refused "sizes.sh: 2 CPUs" "$here/run.sh" DRY_RUN=1 SERVER_CPUS=2 SERVER_MEMORY_MB=64000 ENGINE=weaviate \
  SOURCE=/src ROWS=1000000 COPIES=2 WORK=/work DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567
# What is run is quoted: a path with a space stays one word.
env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE="/my src" ROWS=1000000 COPIES=1 \
  WORK="/my work" DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > "$tmp/plan"
must "--fixture /my\\ src"
# Really run, in a clean repository of its own at another commit than asked: it stops at the commit check.
repo="$tmp/repo"
mkdir -p "$repo/scripts" "$repo/.github/workflows"
cp -r "$here" "$repo/scripts/bench-scale"
cp "$here/../../.github/workflows/scale.yml" "$repo/.github/workflows/scale.yml"
git -C "$repo" init -q
git -C "$repo" add -A
git -C "$repo" -c user.name=t -c user.email=t@example.invalid commit -q -m t
RUNENV=("${armed[@]}" SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 WORK="$tmp/w" DEST=bench@keep.invalid:/keep/run1)
WRONG=0123456789abcdef0123456789abcdef01234567
stopped_at "rev-parse HEAD" "$repo/scripts/bench-scale/run.sh" "${RUNENV[@]}" COMMIT=$WRONG
# An untracked file that is no build input is tolerated (the check goes on to the commit).
echo x > "$repo/notes.txt"
stopped_at "rev-parse HEAD" "$repo/scripts/bench-scale/run.sh" "${RUNENV[@]}" COMMIT=$WRONG
# An untracked source file is not.
mkdir -p "$repo/crates" && echo x > "$repo/crates/new.rs"
stopped_at "status --porcelain" "$repo/scripts/bench-scale/run.sh" "${RUNENV[@]}" COMMIT="$(git -C "$repo" rev-parse HEAD)"
rm -r "$repo/crates"
# A tracked file changed OUTSIDE the build inputs is refused too (the first half of the check).
echo "# changed" >> "$repo/README.md" 2> /dev/null || true
git -C "$repo" ls-files --error-unmatch README.md > /dev/null 2>&1 || { echo readme > "$repo/README.md"; git -C "$repo" add README.md; git -C "$repo" -c user.name=t -c user.email=t@example.invalid commit -q -m readme; echo "# changed" >> "$repo/README.md"; }
stopped_at "status --porcelain" "$repo/scripts/bench-scale/run.sh" "${RUNENV[@]}" COMMIT="$(git -C "$repo" rev-parse HEAD)"
git -C "$repo" checkout -q README.md
# A WORK directory inside the checkout does not make the checkout dirty: the check comes before anything is written there.
stopped_at "rev-parse HEAD" "$repo/scripts/bench-scale/run.sh" "${RUNENV[@]}" WORK="$repo/scripts/work" COMMIT=$WRONG
rm -rf "$repo/scripts/work"
# A tracked file changed is refused before the commit is looked at.
echo "# changed" >> "$repo/scripts/bench-scale/sizes.sh"
stopped_at "status --porcelain" "$repo/scripts/bench-scale/run.sh" "${RUNENV[@]}" COMMIT="$(git -C "$repo" rev-parse HEAD)"
git -C "$repo" checkout -q scripts/bench-scale/sizes.sh
# A destination that cannot take a file stops the run before it starts.
cat > "$tmp/rsync-fails" <<'SH'
#!/usr/bin/env bash
exit 23
SH
chmod +x "$tmp/rsync-fails"
refused "cannot be written to" "$repo/scripts/bench-scale/run.sh" "${armed[@]}" RSYNC="$tmp/rsync-fails" SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 \
  WORK="$tmp/w3" DEST=bench@keep.invalid:/keep/run1 COMMIT="$(git -C "$repo" rev-parse HEAD)"
# Refused: a commit that is not a full hash; an engine that is neither.
if env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=vellev SOURCE=/src ROWS=1 COPIES=2 WORK=/w COMMIT=abc \
  IMAGE_TAR=/i BUILT_SHA256=aa "$here/run.sh" > /dev/null 2>&1; then
  echo "a short commit was accepted" >&2
  failed=1
fi
if env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=both SOURCE=/src ROWS=1 COPIES=2 WORK=/w \
  COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > /dev/null 2>&1; then
  echo "both engines were accepted" >&2
  failed=1
fi

# The real exit path: a run that fails after the shipper started still copies
# the last time, keeps its own exit status, and deletes the server.
repo2="$tmp/repo2"
cp -r "$repo" "$repo2"
git -C "$repo2" checkout -q -- . 2> /dev/null || true
cat > "$tmp/rsync-log" <<'SH'
#!/usr/bin/env bash
echo "$*" >> "$RLOG"
SH
chmod +x "$tmp/rsync-log"
mkdir -p "$tmp/stubbin"; printf '#!/usr/bin/env bash\nexit 1\n' > "$tmp/stubbin/cargo"; chmod +x "$tmp/stubbin/cargo"
head="$(git -C "$repo2" rev-parse HEAD)"
set +e
env "${armed[@]}" RSYNC="$tmp/rsync-log" RLOG="$tmp/rlog" SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 \
  WORK="$tmp/w4" DEST=bench@keep.invalid:/keep/run1 COMMIT="$head" PATH="$tmp/stubbin:$PATH" \
  "$repo2/scripts/bench-scale/run.sh" > "$tmp/out4" 2>&1
status=$?
set -e
[ "$status" != 0 ] || fail "a run that cannot build reported success"
grep -q "run.log" "$tmp/rlog" || fail "no last copy of the log after a failed run"
grep -q "^DELETE .*servers/4242" "$tmp/api/calls" || fail "the server was not deleted after the results were shipped"
# A last copy that fails keeps the server (the figures are not safe).
rm -f "$tmp/api/calls"
cat > "$tmp/rsync-bad" <<'SH'
#!/usr/bin/env bash
[ "$1" = -a ] && [[ "$*" == *ship-check* ]] && exit 0
exit 23
SH
chmod +x "$tmp/rsync-bad"
set +e
env "${armed[@]}" RSYNC="$tmp/rsync-bad" TRIES=1 PAUSE=0 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 \
  WORK="$tmp/w5" DEST=bench@keep.invalid:/keep/run1 COMMIT="$head" PATH="$tmp/stubbin:$PATH" "$repo2/scripts/bench-scale/run.sh" > "$tmp/out5" 2>&1
set -e
grep -q "^DELETE .*servers/4242" "$tmp/api/calls" 2> /dev/null && fail "the server was deleted though the results were not off it"
# KEEP_SERVER=1 keeps it.
rm -f "$tmp/api/calls"; echo '{"server":{"id":4242}}' > "$tmp/api/server.json"
set +e
env "${armed[@]}" RSYNC="$tmp/rsync-log" RLOG="$tmp/rlog2" KEEP_SERVER=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 \
  WORK="$tmp/w7" DEST=bench@keep.invalid:/keep/run1 COMMIT="$head" PATH="$tmp/stubbin:$PATH" "$repo2/scripts/bench-scale/run.sh" > "$tmp/out7" 2>&1
set -e
grep -q "^DELETE .*servers/4242" "$tmp/api/calls" 2> /dev/null && fail "KEEP_SERVER=1 did not keep the server"
# A destination that cannot take a probe file stops the run BEFORE the build.
rm -f "$tmp/cargo-ran"; printf '#!/usr/bin/env bash\ntouch "%s"\nexit 1\n' "$tmp/cargo-ran" > "$tmp/stubbin/cargo"
set +e
env "${armed[@]}" RSYNC="$tmp/rsync-fails" SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 \
  WORK="$tmp/w8" DEST=bench@keep.invalid:/keep/run1 COMMIT="$head" PATH="$tmp/stubbin:$PATH" "$repo2/scripts/bench-scale/run.sh" > "$tmp/out8" 2>&1
set -e
[ ! -e "$tmp/cargo-ran" ] || fail "the build started though DEST cannot take a file"
exit "$failed"
