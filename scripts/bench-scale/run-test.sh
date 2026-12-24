#!/usr/bin/env bash
# run.sh's plan, as DRY_RUN=1 prints it, on a server of 32 CPUs and 128 GB.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
failed=0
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
# A server that will not delete itself in time is not run on.
refused "armed.sh: no token" "$here/run.sh" SYSTEMCTL="$tmp/systemctl" TOKEN_FILE="$tmp/none" HOURS_FILE="$tmp/hours" \
  SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=2 WORK="$tmp/w2" \
  DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567
# A server too small for the pinning stops the script before anything is planned.
refused "sizes.sh: 2 CPUs" "$here/run.sh" DRY_RUN=1 SERVER_CPUS=2 SERVER_MEMORY_MB=64000 ENGINE=weaviate \
  SOURCE=/src ROWS=1000000 COPIES=2 WORK=/work DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567
# What is run is quoted: a path with a space stays one word.
env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE="/my src" ROWS=1000000 COPIES=1 \
  WORK="/my work" DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > "$tmp/plan"
must "--fixture /my\\ src"
# An armed server, as armed.sh sees one.
printf '#!/usr/bin/env bash\necho active\n' > "$tmp/systemctl"
chmod +x "$tmp/systemctl"
echo secret > "$tmp/token"
echo 6 > "$tmp/hours"
armed=(SYSTEMCTL="$tmp/systemctl" TOKEN_FILE="$tmp/token" HOURS_FILE="$tmp/hours")
# Really run, in a clean repository of its own at another commit than asked: it stops at the commit check.
repo="$tmp/repo"
mkdir -p "$repo/scripts" "$repo/.github/workflows"
cp -r "$here" "$repo/scripts/bench-scale"
cp "$here/../../.github/workflows/scale.yml" "$repo/.github/workflows/scale.yml"
git -C "$repo" init -q
git -C "$repo" add -A
git -C "$repo" -c user.name=t -c user.email=t@example.invalid commit -q -m t
refused "rev-parse HEAD" "$repo/scripts/bench-scale/run.sh" "${armed[@]}" SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 \
  WORK="$tmp/w" DEST=bench@keep.invalid:/keep/run1 COMMIT=0123456789abcdef0123456789abcdef01234567
# A checkout with a tracked file changed is refused before that.
echo "# changed" >> "$repo/scripts/bench-scale/sizes.sh"
refused "status --porcelain" "$repo/scripts/bench-scale/run.sh" "${armed[@]}" SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 \
  WORK="$tmp/w" DEST=bench@keep.invalid:/keep/run1 COMMIT="$(git -C "$repo" rev-parse HEAD)"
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
exit "$failed"
