# What would point to which cause (written before the first run; not to be changed after)

Steady load, 420 s, 5 runs each: `base` (af2b7bd7), `purge` (the same image with
jemalloc's dirty_decay_ms and muzzy_decay_ms at 0), `keep` (af2b7bd7 with draft
#334's product change). All images carry the same added log lines for loads; no
other change. Each job runs one of each arm, in a rotating order.

## Cause A: the tenant let go is loaded straight back

- In `base`, after a let-go that is followed by the climb to the limit, a
  "load begins" for that tenant is logged **before** the climb's top (before
  death), and most of the climb after the let-go comes after that line.
- `keep` shows no let-go of a tenant in use and no kill.
- Against it: no load of that tenant begins before the top of the climb, or the
  climb after the let-go is mostly over before the load begins.

## Cause B: jemalloc holds freed pages while new ones are taken

- In `base`, resident minus allocated grows during the climb by most of the
  climb's size.
- `purge` keeps resident minus allocated roughly flat through a let-go, and has
  fewer or no climbs to the limit.
- Against it: `purge` climbs and dies as `base` does.

## Cause C: live memory that nothing counts (the merge under way, a load, a request)

- jemalloc's allocated bytes rise by most of the climb, or the memory outside
  jemalloc (anon minus resident) does.
- `purge` changes nothing; the climb starts before the let-go.

A and B can both hold: a load asking for new pages while the freed ones are still
resident. Then `purge` and `keep` both help.

## How much the counts can say

Earlier steady runs were killed 4 times in 6. With 5 runs an arm, only 0 kills
against 4 or 5 is unlikely by chance (0 against 4: p about 0.05). Anything
closer is not a difference. A run with no let-go says nothing about the climb
after one, so let-gos are counted beside kills, and the timelines are read, not
only the counts. Sampling every 0.2 s and the added log lines can shift timing;
they are the same in all three arms. `purge` costs CPU, which can shift it too.
