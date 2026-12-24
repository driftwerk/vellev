#!/usr/bin/env bash
# The rule that turns a server's size into the run's pinning (sizes.sh).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
failed=0
expect() {
  local want="$1" cpus="$2" mem="${3:-}" got
  got="$("$here/sizes.sh" "$cpus" ${mem:+"$mem"} 2>&1 || true)"
  if [ "$got" != "$want" ]; then
    echo "expected '$want' for $cpus CPUs, $mem MB, got '$got'" >&2
    failed=1
  fi
}
# The engine keeps production's three CPUs, the client the rest; the engine's
# memory is three quarters of the machine in whole GiB, never under the 1M
# run's 10 GiB.
expect "engine_cpuset=0-2 engine_cpus=3 memory_mb=12288 client_cpuset=3-3" 4 16384
expect "engine_cpuset=0-2 engine_cpus=3 memory_mb=47104 client_cpuset=3-15" 16 64000
expect "engine_cpuset=0-2 engine_cpus=3 memory_mb=95232 client_cpuset=3-31" 32 128000
expect "engine_cpuset=0-2 engine_cpus=3 memory_mb=10240 client_cpuset=3-3" 4 15000
# Too small: under 4 CPUs, or under 14,000 MB (a 16 GB runner reports less).
expect "sizes.sh: 3 CPUs: the engine takes 3 and the client needs 1" 3 64000
expect "sizes.sh: 8000 MB: under 14000" 16 8000
expect "sizes.sh: usage: sizes.sh CPUS MEMORY_MB" 16
exit "$failed"
