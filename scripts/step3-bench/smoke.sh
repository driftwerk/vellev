#!/usr/bin/env bash
# A smoke of the step 3 bench on a CI runner: arm b alone, a 60 s settle and
# a 300 s soak, at SCALE of the preload. It asks whether the runner holds the
# bench, and judges none of the bench's marks. It passes if arm-b.json is
# written and neither disk nor memory ran out. Every figure is printed as it
# is sampled, so a killed job leaves them in its log.
#
#   scripts/step3-bench/smoke.sh SCALE
set -uo pipefail

scale=$1
root=/tmp/step3-smoke
fixture=$root/fixture out=$root/out data=$root/data keep=$root/keep
mkdir -p "$out" "$keep"

mem() { awk -v f="$1:" '$1==f{print $2 * 1024}' /proc/meminfo; }
disk_free() { df -B1 --output=avail /tmp | tail -1 | tr -d ' '; }

echo "SMOKE: none of the bench's marks is judged, whatever the bench prints."
echo "FIGURE start scale=$scale cpus=$(nproc) ram_bytes=$(mem MemTotal) ram_available_bytes=$(mem MemAvailable) swap_bytes=$(mem SwapTotal) disk_free_bytes=$(disk_free)"
df -h / /tmp

# Every 5 s, a line every 30 s and at each new extreme by 256 MiB or more.
monitor() {
  local least_mem least_disk least_swap most_node=0 step=$((256 * 1024 * 1024)) n=0
  least_mem=$(mem MemAvailable) least_disk=$(disk_free) least_swap=$(mem SwapFree)
  local said_mem=$least_mem said_disk=$least_disk said_node=0
  while :; do
    local m d s now=0 peak=0 scope say=0
    m=$(mem MemAvailable) d=$(disk_free) s=$(mem SwapFree)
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
      echo "FIGURE t=$(date +%T) available_bytes=$m least_available_bytes=$least_mem least_swap_free_bytes=$least_swap disk_free_bytes=$d least_disk_free_bytes=$least_disk node_bytes=$now node_peak_bytes=$most_node"
      said_mem=$least_mem said_disk=$least_disk said_node=$most_node
    fi
    echo "$least_mem $least_disk $least_swap $most_node" > "$keep/extremes"
    n=$((n + 1))
    sleep 5
  done
}
monitor &
monitor_pid=$!
# The node's log is written as root; follow it for the preload's lines.
touch "$root/following"
sudo tail -n +1 -F "$out/arm-b.log" 2> /dev/null | grep --line-buffered '^preloaded' | sed -u 's/^/FIGURE /' | cut -c1-400 &
follow_pid=$!

started=$(date +%s)
STEP3_SCALE=$scale STEP3_SOAK_SECS=300 STEP3_SETTLE_SECS=60 \
  scripts/step3-bench/run.sh "$fixture" "$out" "$data" b
status=$?
echo "FIGURE run_sh_exit=$status run_sh_seconds=$(($(date +%s) - started))"

kill "$monitor_pid" 2> /dev/null
sudo pkill -f "tail -n \+1 -F $out/arm-b.log" 2> /dev/null
wait "$monitor_pid" "$follow_pid" 2> /dev/null

sudo chmod -R a+rX "$out"
for f in arm-b.json load-b.json arm-b.log load-b.log machine.txt summary.md verdict.json compare.log; do
  [ -f "$out/$f" ] && cp "$out/$f" "$keep/"
done

read -r least_mem least_disk least_swap most_node < "$keep/extremes"
ooms=$(sudo dmesg 2> /dev/null | grep -ciE 'out of memory|oom-kill|killed process')
full=$(cat "$out"/*.log 2> /dev/null | grep -c 'No space left')
echo "FIGURE end least_available_bytes=$least_mem least_swap_free_bytes=$least_swap least_disk_free_bytes=$least_disk node_peak_bytes=$most_node kernel_oom_lines=$ooms no_space_lines=$full"
[ -f "$keep/arm-b.json" ] && jq -c '{preload_s: .run.preload_s, soak_s: .run.soak_s, memory: .memory, invalid: .invalid}' "$keep/arm-b.json" | sed 's/^/FIGURE arm /'

verdict=pass
[ -f "$keep/arm-b.json" ] || verdict="fail: arm-b.json was not written"
[ "$ooms" = 0 ] || verdict="fail: the kernel ran out of memory"
[ "$full" = 0 ] && [ "$least_disk" -gt 0 ] || verdict="fail: the disk ran out"
echo "SMOKE at scale $scale: $verdict (run.sh exit $status). None of the bench's marks is judged." | tee -a "$GITHUB_STEP_SUMMARY"
[ "$verdict" = pass ]
