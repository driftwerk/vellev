#!/usr/bin/env bash
# Run a command that must fail on an assertion: `expect-failure.sh MESSAGE
# COMMAND...`. The job fails if the command passes, if it does not compile,
# if nothing panicked, or if the panic does not carry MESSAGE.
set -uo pipefail
message="$1"
shift
"$@" 2>&1 | tee expect-failure.log
status=${PIPESTATUS[0]}
if [ "$status" -eq 0 ]; then
  echo "::error::the command passed, and it was to fail on: $message"
  exit 1
fi
if grep -qE 'could not compile|^error\[E[0-9]+\]' expect-failure.log; then
  echo "::error::the command did not compile, and it was to fail on: $message"
  exit 1
fi
if ! grep -q 'panicked at' expect-failure.log; then
  echo "::error::the command failed, but not on an assertion"
  exit 1
fi
if ! grep -qF "$message" expect-failure.log; then
  echo "::error::the command failed on another assertion than: $message"
  exit 1
fi
echo "failed as it should, on: $message"
