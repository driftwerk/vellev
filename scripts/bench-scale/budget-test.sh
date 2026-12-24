#!/usr/bin/env bash
# The hours a server may live inside a spend cap (budget.sh).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
failed=0
expect() {
  local want="$1" got
  shift
  got="$(env "$@" "$here/budget.sh" 2>&1 || true)"
  if [ "$got" != "$want" ]; then
    echo "expected '$want' for $*, got '$got'" >&2
    failed=1
  fi
}
# EUR 0.7267 an hour before VAT (EUR 0.8720 with it: VAT 20%, read from Hetzner
# on 24 December), USD 1.0678 to the euro, USD 6 with VAT.
# 6 / (0.7267 * 1.20 * 1.0678) = 6.444 hours.
# VAT is a setting (VAT=0.19 gives 6.7 for a cap of 6.2) and the default is 20%.
expect "6.6" BILLED_BY=minute CAP_USD=6.2
expect "6.7" BILLED_BY=minute CAP_USD=6.2 VAT=0.19
expect "6.4" BILLED_BY=minute
# A started hour is paid for whole: the server goes before the sixth hour is out.
expect "6" BILLED_BY=started_hour
expect "6" # the default is the cautious one
# 1.18 to the euro: 5.88 hours, 5 whole.
expect "5.8" BILLED_BY=minute USD_PER_EUR=1.18
expect "5" USD_PER_EUR=1.18
# A dearer server, a smaller cap.
expect "2.6" BILLED_BY=minute PRICE_EUR_HOUR=1.5 CAP_USD=5
expect "budget.sh: BILLED_BY is minute or started_hour, not week" BILLED_BY=week
expect "budget.sh: a cap that does not buy an hour" CAP_USD=0.5
exit "$failed"
