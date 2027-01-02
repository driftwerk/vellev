#!/usr/bin/env bash
# A smoke of the step 3 bench on a CI runner: arm b alone, a 60 s settle and
# a 300 s soak, at SCALE of the preload. It asks whether the runner holds the
# bench, and judges none of the bench's marks. It passes if arm-b.json is
# written and neither disk nor memory ran out: the disk counts as run out
# under 1 GiB free, as a write can fail with some still free. Every figure is
# printed as it is sampled, so a killed job leaves them in its log.
#
#   scripts/step3-bench/smoke.sh SCALE
set -uo pipefail

scale=$1
root=/tmp/step3-smoke
fixture=$root/fixture out=$root/out data=$root/data keep=$root/keep
floor=$((1024 * 1024 * 1024))
mkdir -p "$out" "$keep"

mem() { awk -v f="$1:" '$1==f{print $2 * 1024}' /proc/meminfo; }
disk_free() { df -B1 --output=avail /tmp | tail -1 | tr -d ' '; }
oom_lines() {
  local log
  log=$(sudo dmesg) || { echo unreadable; return; }
  grep -ciE 'out of memory|oom-kill|killed process' <<< "$log"
}

echo "SMOKE: none of the bench's marks is judged, whatever the bench prints."
echo "FIGURE start scale=$scale cpus=$(nproc) ram_bytes=$(mem MemTotal) ram_available_bytes=$(mem MemAvailable) swap_bytes=$(mem SwapTotal) disk_free_bytes_with_fixture=$(disk_free)"
df -h / /tmp
ooms_before=$(oom_lines)

# Every 5 s, a line every 30 s and at each new extreme by 256 MiB or more.
# The extremes are kept apart for the build and for the arm, which begins
# when its log appears. cgroup figures are of the node's scope, page cache
# included: its heap and RSS are in arm-b.json.
monitor() {
  local phase=build least_mem least_disk least_swap most_node=0 step=$((256 * 1024 * 1024)) n=0
  least_mem=$(mem MemAvailable) least_disk=$(disk_free) least_swap=$(mem SwapFree)
  local said_mem=$least_mem said_disk=$least_disk said_node=0
  while :; do
    local m d s now=0 peak=0 scope say=0
    m=$(mem MemAvailable) d=$(disk_free) s=$(mem SwapFree)
    if [ "$phase" = build ] && [ -e "$out/arm-b.log" ]; then
      echo "FIGURE build_over least_available_bytes=$least_mem least_swap_free_bytes=$least_swap least_disk_free_bytes=$least_disk"
      phase=arm least_mem=$m least_disk=$d least_swap=$s
      said_mem=$m said_disk=$d
    fi
    scope=$(find /sys/fs/cgroup -type d -name 'step3-node-b-*.scope' 2> /dev/null | head -1)
    if [ -n "$scope" ]; then
      now=$(cat "$scope/memory.current" 2> /dev/null || echo 0)
      peak=$(cat "$scope/memory.peak" 2> /dev/null || echo 0)
      awk '$1=="oom_kill" && $2>0' "$scope/memory.events" 2> /dev/null | sed 's/^/FIGURE node_cgroup_/'
    fi
    ((m < least_mem)) && least_mem=$m
    ((d < least_disk)) && least_disk=$d
    ((s < least_swap)) && least_swap=$s
    ((peak > most_node)) && most_node=$peak
    ((said_mem - least_mem >= step)) && say=1
    ((said_disk - least_disk >= step)) && say=1
    ((most_node - said_node >= step)) && say=1
    if ((say == 1 || n % 6 == 0)); then
      echo "FIGURE t=$(date +%T) phase=$phase available_bytes=$m least_available_bytes=$least_mem least_swap_free_bytes=$least_swap disk_free_bytes=$d least_disk_free_bytes=$least_disk node_cgroup_bytes=$now node_cgroup_peak_bytes=$most_node"
      said_mem=$least_mem said_disk=$least_disk said_node=$most_node
    fi
    echo "$phase $least_mem $least_disk $least_swap $most_node" >> "$keep/samples"
    n=$((n + 1))
    sleep 5
  done
}
: > "$keep/samples"
monitor &
monitor_pid=$!
# The node's log is written as root; follow it for the preload's lines. The
# first follows libtest's "test step3_arm ... " on one line. Nothing here
# may buffer: a killed job must already have them.
sudo tail -n +1 -F "$out/arm-b.log" 2> /dev/null |
  grep --line-buffered -o 'preloaded.*' |
  sed -u -E 's/^(.{0,400}).*/FIGURE \1/' &
follow_pid=$!

started=$(date +%s)
STEP3_SCALE=$scale STEP3_SOAK_SECS=300 STEP3_SETTLE_SECS=60 STEP3_READY_WITHIN_SECS=12000 \
  scripts/step3-bench/run.sh "$fixture" "$out" "$data" b
status=$?
echo "FIGURE run_sh_exit=$status run_sh_seconds=$(($(date +%s) - started))"

kill "$monitor_pid" 2> /dev/null
sudo pkill -f "tail -n \+1 -F $out/arm-b.log" 2> /dev/null
wait "$monitor_pid" "$follow_pid" 2> /dev/null

sudo chmod -R a+rX "$out"

# Over both phases.
read -r least_mem least_disk least_swap most_node < <(awk '
  NR == 1 { m = $2; d = $3; s = $4 }
  { if ($2 < m) m = $2; if ($3 < d) d = $3; if ($4 < s) s = $4; if ($5 > n) n = $5 }
  END { printf "%.0f %.0f %.0f %.0f\n", m, d, s, n }' "$keep/samples")
ooms_after=$(oom_lines)
full=$(cat "$out"/*.log 2> /dev/null | grep -c 'No space left')
echo "FIGURE end least_available_bytes=$least_mem least_swap_free_bytes=$least_swap least_disk_free_bytes=$least_disk node_cgroup_peak_bytes=$most_node kernel_oom_lines_before=$ooms_before after=$ooms_after no_space_lines=$full disk_free_bytes=$(disk_free)"
invalid="no arm-b.json"
if [ -f "$out/arm-b.json" ]; then
  jq -c '{preload_s: .run.preload_s, soak_s: .run.soak_s, memory: .memory}' "$out/arm-b.json" | sed 's/^/FIGURE arm /'
  invalid=$(jq -c '.invalid' "$out/arm-b.json")
fi
if [ -f "$out/load-b.json" ]; then
  jq -c '{rows_in_soak: .writes.rows_in_soak, refused: .writes.refused, failed: .writes.failed, read_failures: .read_failures, invalid: .invalid}' "$out/load-b.json" | sed 's/^/FIGURE load /'
else
  echo "FIGURE load no load-b.json: the load generator did not report"
fi

verdict=pass
[ -f "$out/arm-b.json" ] || verdict="fail: arm-b.json was not written"
[ "$ooms_before" != unreadable ] && [ "$ooms_after" = "$ooms_before" ] || verdict="fail: the kernel ran out of memory, or its log could not be read"
[ "$full" = 0 ] && [ -n "$least_disk" ] && [ "$least_disk" -ge "$floor" ] || verdict="fail: the disk ran out (under 1 GiB free, or a write said so)"
echo "SMOKE at scale $scale: $verdict (run.sh exit $status; the arm's own invalid: $invalid). None of the bench's marks is judged." | tee -a "$GITHUB_STEP_SUMMARY"
[ "$verdict" = pass ]
