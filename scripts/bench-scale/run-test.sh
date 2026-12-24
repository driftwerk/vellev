#!/usr/bin/env bash
# run.sh's plan, as DRY_RUN=1 prints it, on a server of 32 CPUs and 128 GB.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
failed=0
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
  WORK=/work COMMIT=0123456789abcdef0123456789abcdef01234567 IMAGE_TAR=/img.tar.zst BUILT_SHA256=aa \
  "$here/run.sh" > "$tmp/plan"
must "scale.py /src /work/scaled --copies 10 --rows 1000000"
must "truth.py /work/scaled/text /work/scaled/vectors /work/scaled/truth"
must "--rows 10000000"
must "--only vellev --matched-only --disk-report --limits 10"
must "--cpuset 0-2 --cpus 3 --memory-mb 95232"
must "taskset -c 3-31"
must "--vellev-commit 0123456789abcdef0123456789abcdef01234567"
must "mkdir -p /work"
must "git -C"
must "status --porcelain"
must "rev-parse HEAD)\" = 0123456789abcdef0123456789abcdef01234567"
must "/usr/local/bin/vellev | cut -d' ' -f1)\" = aa"
must "zstd -dc /img.tar.zst | docker load"
# One engine at a time: never both.
mustnot "--only weaviate"
env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=2 \
  WORK=/work COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > "$tmp/plan"
must "--only weaviate"
must "--memory-mb 47104"
mustnot "--only vellev"
mustnot "IMAGE_TAR"
# The truth that goes with the rows: the published slice, never the full one for fewer rows.
env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=100000 COPIES=1 \
  WORK=/work COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > "$tmp/plan"
must "--truth /src/truth/truth-100000.jsonl"
env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 \
  WORK=/work COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > "$tmp/plan"
must "--truth /src/truth/truth.jsonl"
if env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=500000 COPIES=1 \
  WORK=/work COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > /dev/null 2>&1; then
  echo "a source slice with no published truth was accepted" >&2
  failed=1
fi
# A server too small for the pinning stops the script before anything is planned.
if env DRY_RUN=1 SERVER_CPUS=2 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=2 \
  WORK=/work COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > "$tmp/plan" 2>&1; then
  echo "a server of 2 CPUs was accepted" >&2
  failed=1
fi
# What is run is quoted: a path with a space stays one word.
env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE="/my src" ROWS=1000000 COPIES=1 \
  WORK="/my work" COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > "$tmp/plan"
must "--fixture /my\\ src"
# Really run (not dry) on a commit that is not the checkout's: it stops at the first check.
if env SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=1 WORK="$tmp/w" \
  COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > /dev/null 2>&1; then
  echo "a run on another commit went on" >&2
  failed=1
fi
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
