#!/usr/bin/env bash
# The step 3 bench compiles outside the image, so check.sh does not see it.
# run.sh is run here up to its compile, with a cargo that only says what it
# was given: each run must compile into a target directory of its own, as
# this checkout's commit (DW-1094). Needs what run.sh needs: Linux, sudo.
set -euo pipefail
repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
work=$(mktemp -d)
trap 'rm -rf "$work" 2> /dev/null || sudo rm -rf "$work"' EXIT
chmod 755 "$work"
mkdir -p "$work/bin" "$work/fixture/vectors/passages"
cat > "$work/bin/cargo" <<'STUB'
#!/usr/bin/env bash
echo "$CARGO_TARGET_DIR $VELLEV_COMMIT" >> "$GIVEN"
exit 1
STUB
chmod +x "$work/bin/cargo"
export GIVEN="$work/given"
for run in first second; do
  # It fails at the stub's compile, which is as far as it is wanted.
  CARGO_TARGET_DIR="$work/shared" PATH="$work/bin:$PATH" \
    "$repo/scripts/step3-bench/run.sh" "$work/fixture" "$work/out-$run" "$work/data-$run" \
    > "$work/log-$run" 2>&1 || true
done
fail() {
  echo "FAIL: $1" >&2
  cat "$work/log-first" "$GIVEN" >&2 || true
  exit 1
}
[ "$(wc -l < "$GIVEN")" = 2 ] || fail "run.sh did not reach its compile twice"
commit=$(git -C "$repo" rev-parse HEAD)
while read -r target built; do
  case "$target" in
    "$repo"/target/step3.??????) ;;
    *) fail "cargo was given the target directory $target, not one of the run's own" ;;
  esac
  [ "$built" = "$commit" ] || fail "cargo was told commit $built, not $commit"
done < "$GIVEN"
[ "$(cut -d' ' -f1 "$GIVEN" | sort -u | wc -l)" = 2 ] || fail "two runs shared a target directory"
echo "step 3 bench: a target directory for each run, built as $commit"
