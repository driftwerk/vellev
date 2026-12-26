# DW-1214: may reads stay as they are? Plan, written before any run

Nothing has run. `restart.py firstread` and `.github/workflows/dw-1214-firstread.yml`
run it, on standard GitHub runners, when this branch is pushed.

## What is measured

A 2 GiB node (no swap), one tenant, 228,750 published rows of 940 characters and
a 1,536-dimension vector, then two writes of 15,250 rows left unflushed, about
250 MiB against a bound of 256. The node is restarted and sent reads only.
Step 1 (`b75c9f1c`) and step 2 (`d9028372`), three tries each: three jobs, each
filling its own state and running both on a copy of it.

Recorded: killed or not, peak anonymous memory (sampled each 20 ms), seconds
from the first ask until a 200, and whether the row count matches.

## The rule

**Leave reads as they are** only if, in all three step 2 tries, the node
survives, the read is answered 200 within 240 s, every row is there, and the
peak leaves 100 MiB or more of 2,048 (peak at most 1,948 MiB).

**Not** if any step 2 try is killed, is not answered, loses a row, or leaves
less than 100 MiB.

A try whose state was not made, or whose job fails for another reason, is
unknown. It is neither, and is run again.

## What the result cannot say

* Anonymous memory is not all the kernel counts against the limit, so the spare
  is at most what is shown.
* It speaks for this shape only: large rows, few and large logs. Many short
  rows are not measured.
* A write is refused only once the bound is reached, so a backlog can pass it by
  one write. Three writes, about 380 MiB, are not measured here.

## Predictions

Earlier, run 51766615614 and 51762287864, a read at 250 MiB on #347, whose read
path step 1 shares: 1,861 and 1,713 MiB.

1. Step 1: survives 3 of 3, peak 1,700 to 1,880 MiB. So step 1 alone meets the
   rule here, and this state does not show reads failing.
2. Step 2: survives 3 of 3, peak below step 1's in the same job, by 50 to
   250 MiB. Low confidence: the logs are larger than a part (64 MiB), so it
   still holds one whole log beside the rows.
3. First-read time: step 2 within a half more or less of step 1. No earlier
   figure.
