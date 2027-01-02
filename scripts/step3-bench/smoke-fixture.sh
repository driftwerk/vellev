#!/usr/bin/env bash
# The published 1M fixture, fetched from its release and checked against the
# checksums committed here, as benchmark.yml does it; no truth, which the
# step 3 bench does not read.
#
#   scripts/step3-bench/smoke-fixture.sh DIR
set -euo pipefail

F=$1
release=fixture-bench-wiki1m-bge-base-v1
sums=$(realpath scripts/bench-fixture/SHA256SUMS)
mkdir -p "$F/download" "$F/text" "$F/vectors"
cd "$F/download"
parts="vectors-passages-0.tar.zst vectors-passages-1.tar.zst vectors-passages-2.tar.zst"
wanted="ATTRIBUTION.md manifest.json passages.jsonl.zst queries.jsonl warmup.jsonl vectors-queries.tar.zst $parts"
for asset in $wanted; do
  gh release download "$release" --repo "$GITHUB_REPOSITORY" --pattern "$asset"
done
for asset in $wanted; do
  grep "  $asset\$" "$sums"
done > wanted.sha256
test "$(wc -l < wanted.sha256)" -eq "$(echo $wanted | wc -w)"
sha256sum --check --strict wanted.sha256
zstd -q -d --long=31 passages.jsonl.zst -o "$F/text/passages.jsonl"
rm passages.jsonl.zst
mv queries.jsonl warmup.jsonl "$F/text/"
mv manifest.json "$F/vectors/"
for part in $parts vectors-queries.tar.zst; do
  zstd -q -dc "$part" | tar -C "$F/vectors" -xf - --exclude='._*' --warning=no-unknown-keyword
  rm "$part"
done
rm -rf "$F/download"
du -sh "$F"
