# DW-1052 design: what one tenant may hold, and what builds may take
Draft 15. No product code. Code at `8c82fee1`. Figures: stage 1 (run 51676427875, 24 jobs, one sender; table in `dw-1052-stage1.md`) and one repeat at 2 GiB, 30 MiB with a different text in every row (run 51688888883), else marked. All MiB.

## Where it stands
- **Today's code is killed:** 18 of 18 runs at 2 GiB (40 to 146 s), **5 of 6 at 4 GiB** (150 to 283 s). No acknowledged row missing in any. **4 GiB alone is no fix.**
- **Recovery alone can kill it:** 4 of 18 at 2 GiB were killed again 13 to 16 s after the restart, with no burst running: loading the published index, replaying the log, then flushing. None of the 5 at 4 GiB. A fix has to bound recovery as well as writes.
- **A 2 GiB node can loop:** with 250 MiB of log to replay behind about 540 MiB of published index, it was killed on every restart, with no burst running. It takes both: behind a smaller published index the same 250 came up. No acknowledged row was missing, but the tenant took no write while it looped. Smaller writes are not shown to rule it out. **On copies of looping test nodes, handing freed pages back at once (a setting, no code) got the node up 3 of 3 times** (below).
- **Bulk moves into production stay held until a node with this backlog restarts safely** (see Production).
- **On 2 GiB the limits below do not hold 30 MiB writes**, hold 15 MiB ones barely if at all, and hold 8 MiB writes only with three changes, together: **freed pages handed back** (a short decay), **merges capped**, and the **write line moved** (all below).

## The sum, by the phase of a write
A write is in one phase at a time (stage 1: no 100 ms sample had one sender's write both waiting and committing), so for one sender take the largest phase, not the total. Several tenants' writes can be in different phases at once: add them.

**Room for writes** = hard line − baseline − allocator − merge reservation − one flush − second live index:

| | 2 GiB, 8 | 2 GiB, 15 | 2 GiB, 30 | 4 GiB, 8 | 4 GiB, 15 | 4 GiB, 30 |
|---|---|---|---|---|---|---|
| hard line (85%) | 1,741 | 1,741 | 1,741 | 3,482 | 3,482 | 3,482 |
| baseline (est.; vectors over HTTP, a local model is **not** in it) | 30 | 30 | 30 | 30 | 30 | 30 |
| fragmentation + metadata (earlier run) | 220 | 220 | 220 | 230 | 230 | 230 |
| merge reservation (assumed cap) and what it replaced | 550 | 550 | 550 | 550 | 550 | 550 |
| one flush, its gauge | 282 | 347 | 381 | 433 | 560 (est.) | 690 |
| second live index (by finished indexes' size) | 55 | 55 | 55 | 55 | 55 | 55 |
| **room for writes and tenants** | **604** | **539** | **505** | **2,184** | **2,057** | **1,927** |

**What one write takes, by phase.** The 30 MiB column is measured (repeat run); 8 and 15 are stage 1's counts, with the vectors made and the log's body scaled from it (est.).

| Phase | 8 | 15 | 30 |
|---|---|---|---|
| arriving and waiting for its vectors (`allocated` above an idle node) | about 90 (est.) | about 175 (est.) | 350 |
| encoding: request, made with texts, rows, log body, frame | 230 | 461 | 912 |
| publishing: the body gone | 173 | 347 | 685 |
| applying: the frame gone (the rows in memory are counted as tenant) | 121 | 243 | 477 |

912 is the measured parts added: request 29, made 206, rows 242, body 227, frame 208. The counter for them at once reads 705 because it never holds body and frame together.

**Left for tenants**, one sender (room − encoding):

| | 2 GiB, 8 | 2 GiB, 15 | 2 GiB, 30 | 4 GiB, 8 | 4 GiB, 15 | 4 GiB, 30 |
|---|---|---|---|---|---|---|
| as the code is | 374 | 78 | **−407** | 1,954 | 1,596 | 1,015 |
| `made` let go before encoding | 428 | 186 | −201 | 2,008 | 1,704 | 1,221 |
| and the log written straight into the frame | 485 | 300 | **26** | 2,065 | 1,818 | 1,448 |
| as the code is, the write line left where it is | 169 | −127 | −612 | 1,544 | 1,186 | 605 |

**30 MiB writes on 2 GiB have no useful room even with both savings, as summed from the copies measured in one run with one sender.** Several senders: each further write committing takes its phase again, each waiting one its waiting figure. A row of the test's shape costs about 3 KiB held, so **say roughly 125,000 to 165,000 rows on 2 GiB at 8 MiB writes** (374 MiB with today's copies, 485 with A1 and A2, both with the three changes above, without which 8 MiB writes were killed; about 55,000 with the write line left where it is). 4 GiB columns are a sum, **not tested**.

**The check against `allocated`** (stage 1, made vectors, median / highest, today's code, merges uncapped, the frame's counter held too long):

| | 2 GiB, 8 | 2 GiB, 15 | 2 GiB, 30 | 4 GiB, 8 | 4 GiB, 30 |
|---|---|---|---|---|---|
| committing | 988 / 1,632 | 952 / 1,435 | 808 / 1,406 | 2,088 / 3,149 | 2,016 / 3,262 |
| waiting | 975 / 1,540 | 833 / 1,265 | 704 / 1,209 | 2,192 / 3,351 | 1,819 / 3,082 |

It does not isolate a term: it includes tenants and merges. It confirms none of the lines above by itself.

How far to trust it:
- In stage 1 the frame's counter outlived the frame and the body was not counted (the log is encoded into one buffer and copied into the frame, `format.rs:415-450`).
- With vectors supplied the copies are far smaller (rows and file about 15 at 8 MiB, 52 at 30).
- Not in it: the curve pass, the cleaner, answers, request bytes as they arrive; a flush's replaced state (the freeing gauge reached 296 at 2 GiB and 543 at 4).
- A flush does run beside a committing write (347 with 481 counted, seen in all three 2 GiB, 30 MiB runs).
- **Freed pages** are taken as handed back. Kept as now they add 160 to 784 at the last line before each kill at 2 GiB (up to 800 in earlier runs).
- **Merge cap:** uncapped, merges reckoned 354 to 618 at 2 GiB and 704 to 1,404 at 4, and twice that is reserved. A 550 reservation is a reckoned peak of 275 (`partition.rs:4397`), about 137,000 rows: **clustered search (200,000 rows) ends** for rows like these, at either size.
- Per-build peaks: not measured.

## The write line
Today, past 75% of memory (1,536 on 2 GiB; `memory.rs:56`) writes are refused when there is enough to flush, and always to a tenant with nothing held or a stuck one (`unflushed.rs:396-415`). The sum runs to the hard line. **Proposed: move that refusal up to the hard line, not remove it.** Below it, what protects the node is the reservation (a computed figure); at it, writes are refused and a merge is stopped. **That is less margin:** if the computed figure is wrong, the 205 MiB between the two lines is gone. A change of behaviour.

## Large writes: ways to make them fit
| Way | Gain at 2 GiB, 30 MiB writes | Cost | What a caller sees |
|---|---|---|---|
| **A1. Let `made` go once the rows have their vectors** (nothing reads it after `partition.rs:2543`; the group committer hands it over, it keeps none) | 206 measured at 30 MiB | very small | nothing |
| **A2. Write the log straight into its frame**, room reserved up front (`framed` and `seal`, `format.rs`); a reservation too small would double the frame, so it must be an upper bound | 227 measured at 30 MiB. With A1, 2 GiB at 30 MiB: 26 left | code in the commit path | nothing |
| **A3. Also** drop the request before encoding (#338 does) and move rows into memory instead of copying | 29 at encoding; more while applying | code in the commit path | nothing |
| **B. Smaller largest write on small nodes** (`VELLEV_MAX_BODY_BYTES`) | at 8 MiB, 374 left as the code is, 485 with A1 and A2 | none to build | a 413: "this node takes writes of at most 8 MiB; send your rows in smaller requests" |
| **C. Work a large write in pieces** | potentially that of B (est.) | large: a request is one log and all or nothing; pieces need several files under one commit, a format change. As separate commits they would show a half-done write | nothing, if it stays all or nothing |
| **D. Refuse early** what cannot fit, from its size | none by itself; it is what makes B, or a limit, answer cleanly | small | retryable 429 if it does not fit now; 413 if it never would on this node |
| **E. Smaller unflushed bound or merge cap** on small nodes | not measured | more segments, slower search | with a bound below what one write is reckoned at (about 250 for 30 MiB of this shape), that write is **refused for good** (`TooLarge`, `vellev-node/src/lib.rs:1532-1543`); a merge cap alone, nothing |

**I would do A1 first** (it costs a line and no caller), **then A2** (with A1, 15 MiB on 2 GiB has about 300), **then B with D** (the node saying what it takes, on 2 GiB at most 15 MiB). B is no fix by itself: today's code was killed with 8 MiB writes. None of these bounds recovery: that takes the tenant limit, admission of replayed rows, and freed pages handed back.

## What was held at the last count before each kill
| | 8 MiB bodies | 30 MiB bodies |
|---|---|---|
| Published rows (their text index) | 259,260 (455 MiB) | 91,510 (147 MiB) |
| In a finished flush build, not yet published | 22,875 | 30,500 |
| The same rows, live until then | 22,875 | 30,500 |
| Text being built (a merge, probably) | none | 32,768 rows |
| In neither the tenant nor the flush-build gauge | ≈ 468 MiB | ≈ 385 MiB |
| Held by the allocator, not in use | ≈ 314 MiB | ≈ 504 MiB |

## Why the 1,741 MiB line did not save it
| | 8 MiB | 30 MiB |
|---|---|---|
| Write line (1,536) first passed | 35 s | 24 s |
| Hard line first sampled past | 97 s (a merge stop was logged at about 64 s, a spike between samples) | 29 s |
| Killed | 98 s | 32 s |
| Resident added after the hard line | ≈ 275 MiB | ≈ 214 MiB |
| Allocated added after it | ≈ 30 MiB | ≈ 55 MiB |

The line refuses new writes and stops one merge. It does not stop what was accepted: its flush, its indexing, its publishing. It acts when the room is already gone. So the limits below are taken **before** work is accepted, from figures the node computes, with the line left as the backstop.

## Starting up is its own case
A limit on incoming writes does not fix it. In the repeat run the node was killed 7.2 s into its first restart, with no burst: the only thing sent was one 10-row write, waiting for the tenant to open. What came together (MiB, one run):

| baseline | published index loaded | unflushed rows replayed | flush build and second live index | fragmentation + metadata (est.) | sum | freed pages held (anon 1,923 − allocated 1,301, which includes the fragmentation) |
|---|---|---|---|---|---|---|
| 30 | 540 | 250 | 381 + 55 | 220 | 1,476 | up to about 600 |

With the freed pages it passes the 1,741 line. Without them 1,476 is under the line **only if the open may use the 550 held for merges** (with it, 2,026). So **the rule to build:** an open's threshold is the line less the overhead, merge reservation included, and no merge is planned while an open, or a tenant it left over budget, needs that room; the open takes room for all three (published, replay, flush) before it starts; freed pages are handed back as it goes. Running replay and flush one after the other does **not** lower the peak, as the replayed rows and the build are both held during the flush; only replaying in lots, each flushed before the next, does. Whether a flush can run that way during an open is **not yet checked** and may be a large change. A tenant over the stated limit must still open where its published index, one lot and its flush fit; where they do not, see section 2. This comes under the same budget as writes.

### A node can loop
Restart trial (runs 51688218349, 51693021411 and 51697651343; 2 GiB, one tenant, 15 MiB writes, after a kill up to 5 starts with no burst, one 10-row write tried). **Measured:**

| run | unflushed rows to replay | starts |
|---|---|---|
| made 1 | 250 MiB | **killed 5 of 5**, 16.8 to 17.6 s in; the write never taken |
| made 3 (rerun; the first try is void, the sampler crashed and no restart ran) | 250 | **killed 5 of 5**, 15.3 to 16.3 s in; the write never taken |
| made 2 | 125 | killed 3, then up (the 4th flushed; the 5th had nothing to replay) |
| trial (made) | 125 | up 5 of 5 (only the 1st had anything to replay) |
| supplied 2 | 16 seen | killed once, then up |
| supplied 1, 3 | none | up 5 of 5 each |

No acknowledged row was missing in any.
- In made 1 and 3 each start found the same 250 MiB to replay: **the flush never committed, so nothing done in one start was kept for the next.** That it would go on for ever is reasoning: made 2 shows a start can get through when the margin is small.
- **Holding writes back does not end it:** none was being sent.
- The rows were then read back from the node in its own 2 GiB. That is **not a way out**: the flush had started there too and had not committed when the count ended and the log stopped, 17 s in, about when the other starts died. It had got less far; why is not known.
- What the runs do support: **once a flush has committed, later starts at 2 GiB stay up** (one later start in made 2, four each in the trial and supplied 2; no more were tried).
- **Getting a looping node back** (reasoning, none tried from a loop): one start with more memory, long enough for the flush to commit, then back. Stage 1's 8 GiB starts read every row back, but were not watched for a commit. Removing the log would lose acknowledged rows. A smaller `VELLEV_MEMORY_MB` cannot shrink one tenant's published index.
- **Smaller writes:** the unflushed bound is memory/8 in bytes, whatever the size of a write, so smaller writes can leave the same backlog (from the code). No run shows a loop below 15 MiB; an 8 MiB run of stage 1 was killed again while loading, restarted once only.

### Can the start-up fix work inside 2 GiB?
**The evidence cannot settle it.**
- Measured: the state after a flush fits, as later starts at 2 GiB stayed up. In the loop the gauges read up to 793 for the tenant (the 250 replayed included) and 347 for the flush build.
- Reasoning: replaying in smaller lots, each flushed before the next, holds only one lot and its build beside the published index, so the path could fit too. Freed pages held beside it (up to about 600 above) could still undo that.
- **Can a flush run in lots during an open? Yes, from the code; not tried.** Today the walk holds every log decoded (`partition.rs:1212`), a checkpoint's replay logs are fetched all at once (`partition.rs:1367`), and a flush belongs to the writer, which is made after the load (`partition.rs:2065`).
  - Committing a checkpoint per lot is **not** free: a manifest can list logs still to replay, but they must end just before it (`State::replayed`), and the first lot's checkpoint would sit between them and the second's. Older releases would call that corrupt.
  - So: build a segment per lot, adopt it in memory **without committing**, and commit one checkpoint at the end listing all of them with nothing to replay. No format change. **With one checkpoint at the end, start-up in lots lowers the peak but makes no progress across restarts: a node that still dies part way keeps nothing and still loops.**
  - **The alternative, a commit per lot,** keeps each lot's progress, so a node that dies part way has less to do next time. Its cost: a changed rule for reading a checkpoint's replay logs, which **older releases refuse as corrupt**, so no rolling back to them while such a checkpoint is the newest (until the last lot's, which has nothing to replay).
  - To change: the walk keeps keys only; replay logs are read a lot at a time; the writer's open loops over apply, build, adopt; a new in-memory adoption in `state.rs`; a manifest taking several new segments. Tests: a kill between lots; rows updated, deleted and collections dropped across lots. **Estimate: 300 to 500 lines and as many of tests**, in the most delicate files.
  - Load order, read in the code (`state.rs`, `from_manifest` and `attach_in`): segments load oldest first and each one's deletions and rows override older ones, which is the order the one checkpoint lists them in. Not tested with updates or deletes across lots.
  - **A read copy is not helped:** it cannot flush, so until the writer's checkpoint is committed a second replica loading the tenant holds the whole backlog.
- **The smallest test that would settle it:** a throwaway patch that replays one lot of at most 64 MiB, flushes it, then takes the next, run on the looping state (made, 15 MiB) with 5 restarts at 2 GiB. All five up and no row lost: it works inside 2 GiB, for this state. Killed: it needs more memory, or more than lots. Its size depends on the unchecked point. (Cheaper, but only tells something if it passes: the same restarts with freed pages handed back at once.)

## Stage 2: trials on test nodes
Runs 51701398376 and 51710132245. One node each unless said. "Looping": killed on 3 of 3 starts first. No acknowledged row missing in any.

| what was tried | result |
|---|---|
| freed pages handed back at once (`_RJEM_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0`), no code | **2 of 2** looping nodes up on the first start (about 217 and 540 MiB published) |
| replay in lots (throwaway patch), freed pages kept | **1 of 1** up on the first start, peak anon 1,685 against about 2,000; then 4 more starts up |
| one start at 4 GiB, then back to 2 GiB (250 MiB backlog) | a read flushed nothing; a 10-row write did; then up 5 of 5 |
| 4 GiB from the start, 501 to 639 MiB to replay, 400 to 800 published | **up 5 of 5 in all 3**; first start peak anon 2,766 to 3,203 against a 3,482 line |

**The comparison** (run 51718409053): three looping nodes (250 MiB to replay behind about 540 published), each node's data and database copied, the page cache dropped, every copy started up to 5 times, orders varied.

| copy | came up | peak anon | rows missing |
|---|---|---|---|
| A: freed pages handed back at once | **3 of 3 on the first start**, then 2 of 2 on the normal settings each | 1,547 to 1,582 | 0 |
| B: nothing changed | **1 of 3** (on its 2nd start); the other two killed 5 of 5 | killed at about 1,970 to 2,020 | 0 |
| C: replay in lots, freed pages kept | **3 of 3 on the first start** | 1,521 to 1,733 | 0 |

So across these runs the setting brought up 5 of 5 looping nodes and lots 4 of 4, each on its first start. One state shape, made vectors, no traffic but one small write; an unchanged node can get through by chance.

Limits:
- Several nodes did not loop and tell nothing. A 125 MiB loop once ended by itself on the 5th start, so one node coming up can be chance.
- More memory alone need not ask for a flush: the thresholds rise with it. With a small backlog a write may not either.
- What the setting and the lots cost in speed: **not measured** (a setting that returns pages at once is expected to cost CPU under load: reasoning).
- The setting was tried as a way out of a loop, not under a write burst, where the node was still killed with decay 0 (above).
- 4 GiB was not tried with more published; by arithmetic the margin goes at about 1,500 MiB (reasoning). One 4 GiB node reached 3,872 MiB anon while its storage was failing.
- The patch is not product code: it was not tested with updates, deletes or a kill between lots.

## Production
**Measured** (production's own metrics, read by Desk, read-only, 2026-12-25 01:14 UTC):
- Unflushed: 30.4 MiB in 4,204 rows, about 7.6 KB a row. 23.1 MiB on 11 December: about 0.5 MiB a day.
- Memory: limit 2 GiB, 823 MiB in use, highest reading 1,284. No out-of-memory kill, no flush failure and no write held back in the 14 days kept.
- The last restart, about 32 hours before, came up healthy with about 30 MiB unflushed.

**Reasoning, not tested:**
- At today's use production is not near the loop.
- It runs `fbc81520`: a flush is due only at 50,000 rows (backlog 200,000), no bound in bytes, none asked for at open. 50,000 rows at 7.6 KB is about 360 MiB, more than the 250 that looped. **So a bulk load could reach that state before a flush is due.** The looping state also had about 540 MiB of published index; production's is not among the figures, and it holds a local model (about 0.5 GiB, design of DW-676) that the tests did not.
- The hub writes 16 rows at a time where the node embeds and 50 to 100 elsewhere (from its code), far below 15 MiB; what counts for the loop is the backlog, not the size of a write.
- **So bulk moves stay held until a node with this backlog restarts safely.**

## 1. A busy tenant whose published index keeps growing
**Proposed: refuse its writes at a stated size** of the tenant's resident figure (published + unflushed; bytes, not rows). The answer is final, not to be retried (proposed 507 `tenant_full`): "tenant X holds as much as this node has memory for; delete rows (the room comes back once they are cleared out), or use a node with more memory". For a tenant that is open, deletes and reads go on; deletes have a small reserve for their tombstones and flush. The size is what the sum leaves for tenants, at most. **It changes behaviour and needs a yes.** The tenant figure must count the first live index at its real size, about 900 bytes a row more than today.

**Tenant and node are two checks.** The stated size is per tenant and can be no more than the node's room; past it the answer is the final 507 above. A tenant under it can be refused because **others** fill the node: idle ones are let go first; while something can still be let go or flushed, a retryable 429 ("this node is out of memory for writes; try again"); when the room is all published data of busy tenants, a final 507 saying the **node** is full, not "delete your rows".

### Getting room back
Today a segment is rewritten for dead rows only at half dead, so deleting 30% frees nothing. **Change: while a tenant is at its limit, rewrite its segment with the most dead rows, if at least a tenth are dead, one at a time, until it is under.** The old segment is already in the tenant figure and the new one comes from the merge reservation, which writes cannot fill (an open may). **The planner's room check has to change for that to be true:** today it reads measured memory against the hard line (`hard_line.rs:55-59`), so held freed pages, or a tenant opened over budget, can pass a rewrite over or stop it. **The watch on the hard line has to change too:** whenever measured memory is at the line it stops the latest planned merge (`hard_line.rs:145-175`), a rewrite included, so it must leave a rewrite inside its reservation alone. With both changes a rewrite is planned again after the merge running ends (nothing queues), and the cap keeps every segment made under it small enough. Until then "a way back" is not assured. A tenant that deletes 30% spread evenly gets about that back and writes again; unevenly, less, as segments under a tenth dead give nothing.
Two cases with no way out but a bigger node, said plainly: less than a tenth dead in every segment (deleting more fixes it), and a segment already larger than the cap (made before this change or on a bigger node).

## 2. Limits on builds, in bytes, flush and merge apart
**Flush: its room is taken when the write is accepted.** One budget: a write is admitted only if `baseline + tenants + rows and live index of every write admitted and not yet applied, this one included + flush peak of all of those and of everything unflushed` fits under the line less the merge reservation and the overhead. It has to add what the table adds: the second live index, each committing write's copies, waiting writes, and replaced state until it is freed. The cleaner, answers and the curve pass stay uncounted. Every flush, a merge's and a curve commit's included, goes through `flushing()` (`partition.rs:2946`), one at a time per tenant, so room taken this way is an upper bound, with these conditions:
- **The exact figure is not known at admission:** `flush_reckoning` reads running totals of applied rows, and a row's text index has no size until it is applied. Admission takes a **worst case**, corrected after apply. The worst case per byte of text is still to be derived from the index structures; if it is many times the usual, it limits how much can be in flight at once.
- **It is not a sum per write.** It steps up when a collection passes 4,000 rows (codes) and again past 200,000 (clusters), so it is worked out on the total of everything unflushed and admitted, never added up write by write.
- **"With nothing that can be freed, a write is taken"** (`unflushed.rs:414`) has to go, or one write always gets past the limit.
A flush then never waits for memory, nor does the flush a merge or curve commit makes first. A stuck upload keeps its rows and their room, and writes get 429 as now. An abandoned build keeps its share until it ends, so a retry does not start a second beside it. That includes a merge whose flush-first fails: its commit builds the same rows again at once (`partition.rs:4525`, then `flushing()`), so while that share is still held the merge is dropped instead of waiting.
**Opens and replays take their room the same way.** An open reserves what its segments hold (#332's charge). Both paths hold every log decoded before any is applied, the checkpoint's replay logs (`partition.rs:1368`) and the walk of the newer ones (`tail`, `partition.rs:1212`), so both take room **as it reads each log**, for the decoded copy, the rows, their live index and their flush. So replayed rows are paid for before any flush of them. It never waits: short of room it lets idle tenants go, then fails with a retryable error and releases what it took. **A tenant accepted on a node may still not reopen on it:** replay holds every unflushed log decoded at once, and the write-time sum reserved copies only for the writes then committing. So replay is taken in lots (see Starting up). **A tenant that is the only one held** is let open over budget, with writes refused while over, **only if** its published index, one lot of its log and that lot's flush fit under an open's threshold. Letting it open regardless, as today, is the loop above. Where they do not fit, it is not opened: the answer is a final error naming a node with more memory, and its rows stay safe in the store but **cannot be read or deleted from here** (a change of behaviour, part of the yes). With the room held by busy tenants, another tenant cannot open until one is idle: that is a cost. A read copy that finds no room is dropped, not grown.
**Restore** (and `restore_from`) reuses the old state's loaded segments and answered requests (`partition.rs:3045`, `3096`), so the old cannot be let go first. It reserves what it adds: the segments it must load, the logs it replays, and the segment it builds from the target's unflushed rows (`partition.rs:3060-3085`). A restore builds through `put_back`, not `flushing()`, so today it is in no flush gauge: it has to take and count its room itself. No room: refused and retryable, and the tenant goes on as it was. A tenant near its limit may be unable to restore on that node.
**Merge: whole or not at all, never waiting.** It reserves twice its reckoned peak before it is planned; the old segments beside it are in the tenant figure. Too big: not planned, counted and logged. One that gathers more than it reserved is given up. It never queues at the merge gate. One at a time at this size.
Reservations are guards inside the blocking work: released on error, cancel and panic.

## 3. The memory in neither gauge
From the heap profiles' last dumps, by where it was allocated (a site is not proof of the present owner; the gauges are up to 2 s older):
- **Merge's copies of rows** (`Run::merged`): 316 / 101 MiB. A running merge has no gauge of what it holds now.
- **Text of a merge being tokenized and indexed**: 0 / 82 MiB and its postings.
- **The live index of unflushed rows** (`apply_prepared`): 36 / 53 MiB, only part of it counted.
- **Encode and serialise buffers**: 40 / 32 MiB; map growth 38 / 21; cleaner 8 / 4; answers 8 / 4.
Not reconciled to the MiB.

**The unflushed limit counts rows and codes, not the live index at its size.** 8,620 bytes a row: vector 6,144; text 940 × 2 = 1,880, the second 940 being the allowance for the filter and keyword indexes; 224 a row; 84 a property; about 200 of binary codes. A published row's text index costs ≈ 1,840, so the allowance is about 900 short. The admission sum above must use the index's real size.

## What the allocator holds and nothing is using
jemalloc 0.6 crate, set only with `background_thread:true`; decay is jemalloc's default, so freed pages are kept about 10 s (`allocator.rs`). Its own figures, at the last line before each kill (MiB):

| | 8 MiB | 30 MiB | 30 MiB, `main`, as is (run 51659496939) | same, decay 0 |
|---|---|---|---|---|
| allocated | 1,548 | 1,269 | 1,125 | 1,672 (peak 1,967) |
| fragmentation (active − allocated) | 55 | 92 | 24 | 138 |
| its metadata | 60 | 60 | 47 | 82 |
| freed, not yet handed back (the rest) | 301 | 351 | 526 (up to 800) | 0 |
| resident | 1,964 | 1,772 | 1,722 | 1,891 (peak 2,135) |

So the unused part is mostly freed pages, not fragmentation (under 140 MiB here). Under load it was up to 700 to 800 MiB (median about 300 to 380).

**What the decay-0 run rules out:** that the node dies only because freed pages are kept. With none kept it was still killed (75 s against 28 s, one run each, not compared), with allocated alone at 1,967 MiB, past the line. It does not rule out that kept pages bring a kill forward, or that handing them back is needed for any limit to hold: a limit computed from live bytes is exceeded by up to 800 MiB if they are left out. So purging (or a shorter decay on a small node) goes with the limits, not instead of them.

## Flushing sooner, in smaller lots
The same rows are held live and again in the build until published, so a smaller lot cuts both. 8 MiB case: three writes to a lot now; one to a lot would save about 300 MiB (estimated, linearly). 30 MiB: one write is already the lot; no gain unless a flush takes part of the memtable. Cost: three times the segments, more merges, each holding old and new. **Not proposed until that cost is measured.**

## Must also be covered before building
Backups (DW-1123's limit, **not yet read**) and request bodies. #334 (keep a busy tenant at the line) is unaffected.

## What stage 2 measures, to choose
- With distinct texts: kills and copies with merges capped, with a short decay, and with the write line moved to the hard line (the case for what protects 1,536 to 1,741).
- Between A and B: the second encode buffer counted, each copy counted until it is really freed, and the largest total held at once. Counters only, in the same jobs.
- Supplied vectors of 1,536 numbers and 940-byte text (is the second kill about row size?).
- Recovery: whether a flush can run in lots during an open; whether a looping node comes back after one start with more memory; restarts at 4 GiB.
- The production-sized load, for the decay's CPU cost.
- Not in stage 2: longer and shorter text.

## Proof
Every burst case, one sender then several, at least 5 minutes: never killed, no acknowledged row missing, every refusal one of those above; **after a kill the node comes back by itself at 2 GiB with every acknowledged row, and stays up**; a restart in the middle of a burst; delete 30% at the limit and write again. One tenant at full speed reaches its limit within a minute or two: "writes still going through" cannot hold for it at 2 GiB.

## The choice, for Kingsley
One sender can write faster than a node can hold, and then it is killed, at 2 GiB and at 4. Something has to give.

**(a) Refuse writes at a stated size.** (Figures: one sender.) Nothing acknowledged is lost. Reads and deletes work for an open tenant; **one that cannot fit a node is not opened there: it cannot be read or deleted from until it is on a bigger node.** past the size a customer is told to delete rows or move to a bigger node. **On 2 GiB it needs (d) and all three changes:** freed pages handed back (CPU cost not measured), merges capped, the write line moved to the hard line (less margin). At 8 MiB writes, about 370 to 490 MiB for the whole node, roughly 125,000 to 165,000 rows of the test's kind (with those changes; about 100,000 if 15 MiB writes are taken): each tenant writing at once takes its own copies out of it. With the write line left where it is, about 170 at 8 MiB with one sender and less with several: **then a 2 GiB node cannot usefully take this load.** Capped merges end clustered vector search (searches over a large collection stay exhaustive and slow as it grows; how much is not measured). Several busy tenants can leave another unable to open.

**(b) A bigger node, with (a).** 4 GiB **alone is no fix** (5 of 6 died). With (a) and the changes, the sum gives about 1,000 MiB at 30 MiB writes (about 340,000 rows) to 1,950 at 8 MiB (about 650,000), as the code is, one sender. Untested; the sum for opening at 4 GiB (unflushed bound 512) and 8 and 16 GiB are not worked out here.

**(c) Keep the published search index on disk.** The text index is about two thirds of what a row costs, so a node might hold two to three times the rows (estimate). Much the largest job: a new on-disk format and new search, merge and load paths, with old data to carry across. It moves the limit and does not remove it.

**(d) A smaller largest write on a small node:** 15 MiB (with A1 and A2) or 8 MiB (without) instead of 32 on 2 GiB. A client sending more is told to send smaller requests; nothing is lost, but clients that send large batches must change.

**Whatever is chosen, the start-up rule has to be built** (reasoning: 4 GiB has had no restart trial): none of (a) to (d) is shown to stop the loop, and a node that loops serves nothing until someone gives it more memory (untried).

**The start-up rule is not shown to work at 2 GiB.** In the loop the counted parts add to less than the line (30 + 543 published + 250 + 347 + 220 = 1,390) and it was still killed, so an admission check alone would have let that open through: it rests on replay in lots and on freed pages handed back, neither tried.

**Recommended: the start-up rule first; then (a), with 4 GiB as the smallest node for large writes. Offer 2 GiB only with (a) and (d), holding about 100,000 rows at 15 MiB writes, 125,000 to 165,000 at 8. Neither size is offered until the burst test and the restart case pass on it. (c) only if rows per node matters enough.**
