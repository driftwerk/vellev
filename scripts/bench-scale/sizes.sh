#!/usr/bin/env bash
# The run's pinning from the server it is given (DW-638): sizes.sh CPUS MEMORY_MB.
# The engine keeps production's three CPUs (0-2) and the client the rest;
# the engine's memory limit is three quarters of the machine in whole GiB,
# never under the 10 GiB of the 1M run. Prints key=value words, on one line.
set -euo pipefail
if [ "$#" -ne 2 ]; then
  echo "sizes.sh: usage: sizes.sh CPUS MEMORY_MB" >&2
  exit 2
fi
cpus="$1"
mem="$2"
if [ "$cpus" -lt 4 ]; then
  echo "sizes.sh: $cpus CPUs: the engine takes 3 and the client needs 1" >&2
  exit 2
fi
if [ "$mem" -lt 14000 ]; then
  echo "sizes.sh: $mem MB: under 14000" >&2
  exit 2
fi
limit=$(( mem * 3 / 4 / 1024 * 1024 ))
if [ "$limit" -lt 10240 ]; then
  limit=10240
fi
echo "engine_cpuset=0-2 engine_cpus=3 memory_mb=$limit client_cpuset=3-$(( cpus - 1 ))"
