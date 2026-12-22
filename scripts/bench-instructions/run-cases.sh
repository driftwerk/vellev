#!/usr/bin/env bash
# Runs every case of the instruction bench under callgrind and writes the
# instructions each search ran in the bench binary's own code to
# OUT/<case>.ir, one integer each. What libc ran for it (memcpy, malloc)
# goes to OUT/<case>.libc and is not gated: it moves with where a buffer
# lies, by up to a per cent of a search, from one run of a commit to the
# next. See own.py.
#
#   run-cases.sh BENCH_BINARY OUT
#
# Collection is switched on only inside `vellev_measured_search`, so the
# fixture's own instructions are not counted. The f32 kernel the machine
# picks must be avx2 under valgrind too, or what is measured is not what a
# node runs.
set -euo pipefail
bench="$1" out="$2"
mkdir -p "$out"
kernel="$(valgrind -q "$bench" --kernel)"
if [ "$kernel" != avx2 ]; then
  echo "FAIL: under valgrind the f32 sums are '$kernel', not avx2" >&2
  exit 1
fi
for case in $("$bench" --list); do
  valgrind --tool=callgrind --callgrind-out-file="$out/$case.callgrind" \
    --collect-atstart=no --toggle-collect=vellev_measured_search \
    --cache-sim=no --dump-instr=no "$bench" "$case" > /dev/null 2> "$out/$case.log" || {
    cat "$out/$case.log" >&2
    echo "FAIL: $case did not run" >&2
    exit 1
  }
  read -r total libc < <(python3 "$(dirname "$0")/own.py" "$out/$case.callgrind" "$(basename "$bench")")
  case "$total" in
    '' | 0) echo "FAIL: $case counted no instructions in $(basename "$bench") (is vellev_measured_search reached?)" >&2; exit 1 ;;
  esac
  printf '%s' "$total" > "$out/$case.ir"
  printf '%s' "$libc" > "$out/$case.libc"
  echo "$case: $total instructions of its own, $libc in libc"
done
