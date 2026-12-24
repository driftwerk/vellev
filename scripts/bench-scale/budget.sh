#!/usr/bin/env bash
# The most hours a server may live so that what it costs, with VAT, stays
# inside a cap (DW-638). Environment, all with the rates in force when this
# was written (read from Hetzner on 24 December; check them again before renting):
#   PRICE_EUR_HOUR  EUR an hour before VAT (CCX53: 0.7267)
#   VAT             20% as 0.20 (EUR 0.8720 an hour with it, 0.7267 without)
#   USD_PER_EUR     1.0678 (ECB, 23 December)
#   CAP_USD         6
#   BILLED_BY       started_hour (a started hour is paid whole: the default,
#                   so the answer is whole hours) or minute (tenths of an hour)
set -euo pipefail
price="${PRICE_EUR_HOUR:-0.7267}"
vat="${VAT:-0.20}"
rate="${USD_PER_EUR:-1.0678}"
cap="${CAP_USD:-6}"
by="${BILLED_BY:-started_hour}"
case "$by" in
  minute | started_hour) ;;
  *) echo "budget.sh: BILLED_BY is minute or started_hour, not $by" >&2; exit 2 ;;
esac
awk -v price="$price" -v vat="$vat" -v rate="$rate" -v cap="$cap" -v by="$by" 'BEGIN {
  hours = cap / (price * (1 + vat) * rate)
  if (by == "started_hour") out = int(hours)
  else out = int(hours * 10 + 1e-9) / 10
  if (out < 1) { print "budget.sh: a cap that does not buy an hour" > "/dev/stderr"; exit 2 }
  print out
}'
