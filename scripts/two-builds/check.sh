#!/usr/bin/env bash
# Two versions built on one machine are two programs, each naming its own
# commit (DW-1094). The image's compile step once kept its target directory
# in a cache every build on a machine shared, and cargo, which goes by file
# times, took the second tree's sources for already built.
#
#   scripts/two-builds/check.sh [REV_A REV_B]
#
# Without revisions, A is HEAD and B is a commit made here on top of it,
# which changes one message in a library crate. Both trees are written out
# before either is built, and `git archive` gives their files their commit's
# time: older than anything a build puts out, which is what hid the fault.
#
# A commit passed to the build rebuilds the crate that reads it, so two
# different hashes alone do not show that nothing else was shared: the
# changed library message is looked for in the second program.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
file=crates/vellev-core/src/object.rs
said='is not a finite number'
marker="$said (two-builds)"

a=$(git rev-parse "${1:-HEAD}^{commit}")
if [ $# -ge 2 ]; then
  b=$(git rev-parse "$2^{commit}")
  marked=0
else
  export GIT_INDEX_FILE="$work/index"
  git read-tree "$a"
  blob=$(git show "$a:$file" | sed "s/$said/$marker/" | git hash-object -w --stdin)
  git update-index --cacheinfo "100644,$blob,$file"
  date=$(git show -s --format=%cI "$a")
  b=$(GIT_AUTHOR_NAME=two-builds GIT_AUTHOR_EMAIL=two-builds@invalid GIT_AUTHOR_DATE="$date" \
    GIT_COMMITTER_NAME=two-builds GIT_COMMITTER_EMAIL=two-builds@invalid GIT_COMMITTER_DATE="$date" \
    git commit-tree "$(git write-tree)" -p "$a" -m 'two-builds: a library message changed')
  unset GIT_INDEX_FILE
  marked=1
fi
if git diff --quiet "$a" "$b" -- crates; then
  echo "$a and $b have the same crates: there is nothing to tell apart" >&2
  echo "(without revisions: is '$said' still in $file?)" >&2
  exit 1
fi

for side in a b; do
  mkdir "$work/$side"
  git archive "${!side}" | tar -x -C "$work/$side"
done
for side in a b; do
  SECONDS=0
  docker buildx build --load --build-arg "VELLEV_COMMIT=${!side}" \
    -t "two-builds:$side" "$work/$side"
  echo "build $side of ${!side}: ${SECONDS}s" | tee -a "$work/times"
  container=$(docker create "two-builds:$side")
  docker cp "$container:/usr/local/bin/vellev" "$work/vellev-$side"
  docker rm "$container" > /dev/null
done

cat "$work/times"
(cd "$work" && sha256sum vellev-a vellev-b)
if cmp -s "$work/vellev-a" "$work/vellev-b"; then
  echo "FAIL: $a and $b built to the same program" >&2
  exit 1
fi
if [ "$marked" = 1 ]; then
  if ! grep -qaF "$marker" "$work/vellev-b"; then
    echo "FAIL: the second program lacks its own library's message: it holds the first build's output" >&2
    exit 1
  fi
  if grep -qaF "$marker" "$work/vellev-a"; then
    echo "FAIL: the first program holds the second's message" >&2
    exit 1
  fi
fi
for side in a b; do
  named=$(docker run --rm "two-builds:$side" commit)
  if [ "$named" != "${!side}" ]; then
    echo "FAIL: the program built from ${!side} names its commit '$named'" >&2
    exit 1
  fi
done
echo "two commits, two programs, each naming its own"
