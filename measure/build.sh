#!/usr/bin/env bash
# DW-1214 scratch. build.sh patched|patched-and-plain
# Tags vellev:step1 and vellev:step2 with the measurement patch, and if asked
# vellev:step1-plain and vellev:step2-plain without; prints each binary's sha256.
set -euo pipefail
here=$PWD
for step in step1 step2; do
  case $step in step1) sha=$STEP1 ;; step2) sha=$STEP2 ;; esac
  tree="$RUNNER_TEMP/$step"
  git worktree add --detach "$tree" "$sha"
  if [ "$1" = patched-and-plain ]; then
    docker build -q --build-arg VELLEV_COMMIT="$sha" -t "vellev:$step-plain" "$tree"
    echo "BINARY $step-plain $sha $(docker run --rm --entrypoint sha256sum "vellev:$step-plain" /usr/local/bin/vellev)"
  fi
  git -C "$tree" apply "$here/measure/$step.patch"
  docker build -q --build-arg VELLEV_COMMIT="$sha" -t "vellev:$step" "$tree"
  echo "BINARY $step $sha $(docker run --rm --entrypoint sha256sum "vellev:$step" /usr/local/bin/vellev)"
done
