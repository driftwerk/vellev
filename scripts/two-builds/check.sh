#!/usr/bin/env bash
# Two versions built on one machine are two programs, each naming its own
# commit (DW-1094). The image's compile step once kept its target directory
# in a cache every build on a machine shared, and cargo, which goes by file
# times, took the second tree's sources for already built.
#
# A is HEAD. B is a commit made here on top of it, which changes one message
# in a library crate. Both trees are written out, their files dated long ago,
# before either is built: older than anything a build puts out, which is
# what hid the fault.
#
# Three builds. A and B are first built told no commit, so that nothing but
# their sources sets them apart: they must differ, B must hold its own
# library's message, and both must say "unknown". B is then built told its
# commit, and must name it. That A's image names HEAD is the Image job's
# to check.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

work=$(mktemp -d)
tag="two-builds-$$"
cleanup() {
  rm -rf "$work"
  docker rmi "$tag:a" "$tag:b" "$tag:named" "$tag:control" > /dev/null 2>&1 || true
}
trap cleanup EXIT
file=crates/vellev-core/src/object.rs
said='is not a finite number'
marker="$said (two-builds)"

a=$(git rev-parse HEAD)
export GIT_INDEX_FILE="$work/index"
git read-tree "$a"
blob=$(git show "$a:$file" | sed "s/$said/$marker/" | git hash-object -w --stdin)
git update-index --cacheinfo "100644,$blob,$file"
b=$(GIT_AUTHOR_NAME=two-builds GIT_AUTHOR_EMAIL=two-builds@invalid \
  GIT_COMMITTER_NAME=two-builds GIT_COMMITTER_EMAIL=two-builds@invalid \
  git commit-tree "$(git write-tree)" -p "$a" -m 'two-builds: a library message changed')
unset GIT_INDEX_FILE
if git diff --quiet "$a" "$b"; then
  echo "B is A: is '$said' still in $file?" >&2
  exit 1
fi

mkdir "$work/a" "$work/b"
git archive "$a" | tar -x -C "$work/a"
git archive "$b" | tar -x -C "$work/b"
# A file no build reads, new in each run: the compile step is run again on a
# machine that has built these trees before, not taken from the layer cache.
# Not --no-cache or --no-cache-filter: with them the second build here got
# nothing of the first's cache mounts, and the check passed the very fault.
echo "$tag $(date +%s%N) a" > "$work/a/two-builds.run"
echo "$tag $(date +%s%N) b" > "$work/b/two-builds.run"
find "$work/a" "$work/b" -exec touch -h -d '2000-01-01 00:00:00' {} +

# Every build here goes through this, the control's too. A flag for docker
# goes in here and nowhere else, so that the control is built with it.
# buildx TAG TREE [COMMIT]
buildx() {
  docker buildx build --progress=plain --load ${3:+--build-arg "VELLEV_COMMIT=$3"} -t "$1" "$2"
}

# The control. The check can see the fault only if a later build finds what
# an earlier one left in a cache mount; where it cannot (another builder,
# a flag that empties mounts, a mount pruned meanwhile), it would pass
# whatever the Dockerfile says. So a small build leaves a file in a mount of
# the faulty shape (no id) before A is built, and another must find it there
# after B.
mkdir "$work/control"
cat > "$work/control/Dockerfile" <<CONTROL
FROM debian:trixie-slim AS build
COPY side /side
RUN --mount=type=cache,target=/left-$tag-$(date +%s%N) \\
    set -- /left-*; if [ "\$(cat /side)" = first ]; then touch "\$1/it"; else test -f "\$1/it"; fi
CONTROL
# control SIDE MESSAGE
control() {
  echo "$1" > "$work/control/side"
  if ! buildx "$tag:control" "$work/control"; then
    echo "FAIL: the control: $2" >&2
    exit 1
  fi
}
control first "its first build failed: see docker's error above"

# build NAME TREE [COMMIT]: the image, and its program copied out.
build() {
  SECONDS=0
  buildx "$tag:$1" "$work/$2" "${3:-}" 2>&1 | tee "$work/log-$1"
  echo "build $1: ${SECONDS}s, Vellev crates compiled: $(grep -c 'Compiling vellev' "$work/log-$1" || true)" |
    tee -a "$work/times"
  # A compile step taken from the layer cache says nothing and shows nothing.
  if ! grep -q 'Finished `release`' "$work/log-$1"; then
    echo "FAIL: build $1 did not run cargo: its compile step came from the layer cache" >&2
    exit 1
  fi
  container=$(docker create "$tag:$1")
  docker cp "$container:/usr/local/bin/vellev" "$work/vellev-$1"
  docker rm "$container" > /dev/null
}
# names NAME COMMIT: what the image says it is.
names() {
  local answer
  answer=$(docker run --rm "$tag:$1" commit)
  if [ "$answer" != "$2" ]; then
    echo "FAIL: build $1 names its commit '$answer', not '$2'" >&2
    exit 1
  fi
}
build a a
build b b
control second "a later build does not find what an earlier one left in a cache mount (or docker failed: see above), so this check cannot see the fault"
(cd "$work" && sha256sum vellev-a vellev-b)
if cmp -s "$work/vellev-a" "$work/vellev-b"; then
  echo "FAIL: two source trees built to the same program" >&2
  exit 1
fi
if ! grep -qaF "$marker" "$work/vellev-b"; then
  echo "FAIL: the second program lacks its own library's message: it holds the first build's output" >&2
  exit 1
fi
if grep -qaF "$marker" "$work/vellev-a"; then
  echo "FAIL: the first program holds the second's message" >&2
  exit 1
fi
names a unknown
names b unknown
build named b "$b"
names named "$b"
cat "$work/times"
echo "two trees, two programs; told its commit, a build names it"
