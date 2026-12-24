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
must "git rev-parse HEAD"
must "sha256sum"
# One engine at a time: never both.
mustnot "--only weaviate"
env DRY_RUN=1 SERVER_CPUS=16 SERVER_MEMORY_MB=64000 ENGINE=weaviate SOURCE=/src ROWS=1000000 COPIES=2 \
  WORK=/work COMMIT=0123456789abcdef0123456789abcdef01234567 "$here/run.sh" > "$tmp/plan"
must "--only weaviate"
must "--memory-mb 47104"
mustnot "--only vellev"
mustnot "IMAGE_TAR"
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
