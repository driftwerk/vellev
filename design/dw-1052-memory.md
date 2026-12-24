# DW-1052 design: what one tenant may hold, and what builds may take
Draft 5. No product code. **Result: on 2 GiB, with writes of 30 MiB, the sum below leaves no useful tenant limit.** Code at `8c82fee1`. One run each (51670572868, 2 GiB, one sender, vectors to be made): a direction, not a limit's exact size.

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

## 1. A busy tenant whose published index keeps growing
**Proposed: refuse its writes at a stated size** of the tenant's resident figure (published + unflushed; bytes, not rows, so it holds for any shape). On 2 GiB there is a limit worth stating only with a smaller largest write: **about 300 MiB (roughly 100,000 rows of this shape), for all tenants on the node together, at 8 MiB writes.** Drafts 3 and 4 said 600 MiB; that sum left out what is below. The answer is final, not to be retried (proposed 507 `tenant_full`): "tenant X holds as much as this node has memory for; delete rows (the room comes back once they are cleared out), or use a node with more memory". Deletes and reads go on; deletes have a small reserve of their own for their tombstones and flush. **It changes behaviour and needs a yes** (choices at the end).

### The sum (MiB), freed pages handed back at once
`hard line − what one write, one flush and one merge need − allocator overhead = tenants`

| | largest write 30 MiB | largest write 8 MiB |
|---|---|---|
| hard line | 1,741 | 1,741 |
| baseline (the runs embedded over HTTP; **a local model is not in this**) | 30 | 30 |
| one flush at its peak (gauge: 348) | 350 | 350 |
| second live index, for rows arriving during the flush (`state.rs:4127`) | 55 | 55 |
| merge **reservation**, and what it replaced until freed | 550 | 550 |
| a committing write's own copies | 360 | 100 |
| writes waiting for their vectors (half the unflushed limit, and one that may pass it) | 160 | 136 |
| fragmentation + metadata (worst seen 138 + 82) | 220 | 220 |
| **left for tenants** | **16** | **300** |

With freed pages kept as the allocator is set now (300 to 525 more, up to 800), **nothing is left in either column.**

What the figures rest on:
- **A write's copies** (`partition.rs:2497-2638`: vectors made, the log's rows, the encoded file, then the rows in memory; only the last is reserved). The stored heap dumps show one extra set of vectors beside the rows in memory, **up to 181 MiB** at 30 MiB writes and 53 at 8, gone by the kill. They also show short-lived buffers of up to 256 MiB that I have not attributed. 360 is the channel's estimate (two vector copies); 100 is mine. Dumps come every 128 MiB allocated and can miss a peak.
- **Waiting writes** hold their bodies, not vectors, so 160 is an upper figure. Under admission they could be let in only from free room, which would return most of it; unproven.
- **Second live index:** estimated from the unflushed bound and the live index's real size.
- **Replaced rows and segments** leave the tenant figure at commit for `tenants_freeing_bytes`. A merge's are charged to the merge allowance (`state.rs:1887`), a flush's are not: both must stay in the sum until freed.
- **Not counted at all:** the pass that makes missing curves, the cleaner, answers.

The two changes the table assumes:
- **Freed pages handed back** (a short decay on a small node; decay 0 left none). CPU cost unmeasured.
- **Merges capped** at a 550 reservation: a reckoned peak of 275, as `partition.rs:4397` reserves twice (`VELLEV_MERGE_BUILD_BYTES`). The largest reckoned peaks seen were 548 and 704. **A 275 cap ends clustering on 2 GiB for rows like these** (rows with little text and small vectors might still reach it): it is about 137,000 rows, and clustering needs segments of 200,000 (`state.rs:49`).

**The sum runs to the hard line, so the write line has to go.** Today, past 1,536 MiB of measured memory (`memory.rs:56`), writes are refused when there is enough to flush, and always to a tenant with nothing held or a stuck one (`unflushed.rs:396-415`), which would turn away loads the sum admits. Proposed: with the budget in place, drop that refusal and keep the hard line. **A change of behaviour, and less margin.** If the write line stays, the sum ends at 1,536: **95 MiB at 8 MiB writes, nothing at 30.**

The tenant figure must also count the first live index at its real size, about 900 bytes a row more than today.

A smaller unflushed bound on a small node would shrink the flush, the second index and the waiting rows (at half, perhaps 250 more); not measured, and it makes more segments.

**Tenant and node are two checks.** The stated size is per tenant and can be no more than the node's room; past it the answer is the final 507 above. A tenant under it can be refused because **others** fill the node: idle ones are let go first; while something can still be let go or flushed, a retryable 429 ("this node is out of memory for writes; try again"); when the room is all published data of busy tenants, a final 507 saying the **node** is full, not "delete your rows".

### Getting room back
Today a segment is rewritten for dead rows only at half dead, so deleting 30% frees nothing. **Change: while a tenant is at its limit, rewrite its segment with the most dead rows, if at least a tenth are dead, one at a time, until it is under.** The old segment is already in the tenant figure and the new one comes from the merge reservation, which tenants cannot fill. **The planner's room check has to change for that to be true:** today it reads measured memory against the hard line (`hard_line.rs:55-59`), so held freed pages, or a tenant opened over budget, can pass a rewrite over or stop it. **The watch on the hard line has to change too:** whenever measured memory is at the line it stops the latest planned merge (`hard_line.rs:145-175`), a rewrite included, so it must leave a rewrite inside its reservation alone. With both changes a rewrite is planned again after the merge running ends (nothing queues), and the cap keeps every segment made under it small enough. Until then "a way back" is not assured. A tenant that deletes 30% spread evenly gets about that back and writes again; unevenly, less, as segments under a tenth dead give nothing.
Two cases with no way out but a bigger node, said plainly: less than a tenth dead in every segment (deleting more fixes it), and a segment already larger than the cap (made before this change or on a bigger node).

## 2. Limits on builds, in bytes, flush and merge apart
**Flush: its room is taken when the write is accepted.** One budget: a write is admitted only if `baseline + tenants + rows and live index of every write admitted and not yet applied, this one included + flush peak of all of those and of everything unflushed` fits under the line less the merge reservation and the overhead. It has to add what the table adds: the second live index, each committing write's copies, waiting writes, and replaced state until it is freed. The cleaner, answers and the curve pass stay uncounted. Every flush, a merge's and a curve commit's included, goes through `flushing()` (`partition.rs:2946`), one at a time per tenant, so room taken this way is an upper bound, with these conditions:
- **The exact figure is not known at admission:** `flush_reckoning` reads running totals of applied rows, and a row's text index has no size until it is applied. Admission takes a **worst case**, corrected after apply. The worst case per byte of text is still to be derived from the index structures; if it is many times the usual, it limits how much can be in flight at once.
- **It is not a sum per write.** It steps up when a collection passes 4,000 rows (codes) and again past 200,000 (clusters), so it is worked out on the total of everything unflushed and admitted, never added up write by write.
- **"With nothing that can be freed, a write is taken"** (`unflushed.rs:414`) has to go, or one write always gets past the limit.
A flush then never waits for memory, nor does the flush a merge or curve commit makes first. A stuck upload keeps its rows and their room, and writes get 429 as now. An abandoned build keeps its share until it ends, so a retry does not start a second beside it. That includes a merge whose flush-first fails: its commit builds the same rows again at once (`partition.rs:4525`, then `flushing()`), so while that share is still held the merge is dropped instead of waiting.
**Opens and replays take their room the same way.** An open reserves what its segments hold (#332's charge). Both paths hold every log decoded before any is applied, the checkpoint's replay logs (`partition.rs:1368`) and the walk of the newer ones (`tail`, `partition.rs:1212`), so both take room **as it reads each log**, for the decoded copy, the rows, their live index and their flush. So replayed rows are paid for before any flush of them. It never waits: short of room it lets idle tenants go, then fails with a retryable error and releases what it took. Rows were admitted by this same sum when written, so a tenant fits on a node of the size that accepted it. **A tenant that is the only one held is always let open**, with writes refused while over (as today, it may then not fit at all: a bigger node). With the room held by busy tenants, another tenant cannot open until one is idle: that is a cost. A read copy that finds no room is dropped, not grown.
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

## To measure before the sizes are set
Three runs of each case, with supplied vectors and 15 MiB bodies; longer and shorter text; each build's reservation against what it took; the tenant figure and a replay's reservation against the heap (both may be low); rows under the merge cap; the cost of a short decay; the line sampled every 100 ms. First: name the short-lived buffers and vector copies in the dumps already stored (no node run). A measuring plan goes to Desk before any run.

## Proof
Every burst case, one sender then several, at least 5 minutes: never killed, no acknowledged row missing, every refusal one of those above; a restart in the middle of one; delete 30% at the limit and write again. One tenant at full speed reaches its limit within a minute or two: "writes still going through" cannot hold for it at 2 GiB.

## The choice, for Kingsley
One sender can write faster than a 2 GiB node can hold, and then the node is killed. Something has to give.

**(a) Refuse writes at a stated size.** Nothing acknowledged is lost; reads and deletes work; past the size a customer is told to delete rows or move to a bigger node. **On 2 GiB it needs (d):** with 30 MiB writes there is no useful size. With (d), and the write line dropped, it is about 300 MiB for the whole node, roughly 100,000 rows of the test's kind (about 940 bytes of text and a 1,536-number vector each). **Its price:** capped merges, which end clustered vector search on 2 GiB (searches over a large collection stay exhaustive, so they get slower as it grows; how much is not measured); freed memory handed back at once, at a CPU cost not yet measured; several busy tenants can leave another unable to open. Whether the node then stays up is what the burst test has to show.

**(b) A bigger node.** Very rough, **not measured**: the 30 MiB-write sum taken from each size's hard line, with the unflushed bound held at 256 MiB (`VELLEV_UNFLUSHED_MB`; left alone it is an eighth of memory, and the figures would be lower) and merges held at 550.

| Node memory | Held by all tenants | Rows of this kind |
|---|---|---|
| 2 GiB | none useful | |
| 4 GiB | about 1.7 GiB | 600,000 |
| 8 GiB | about 5.1 GiB | 1,800,000 |
| 16 GiB | about 11.9 GiB | 4,200,000 |

It also holds fragmentation and metadata at the 220 MiB seen on 2 GiB; they will likely grow with what is held, so the larger rows are optimistic.

With merges held at 550, **clustered search stays off at every size**. Bringing it back needs a reservation of roughly 800 MiB or more (an estimate), about 250 MiB off each row of the table.

This is not instead of (a): without a limit a bigger node is killed too, only later.

**(d) A smaller largest write on a small node.** 8 MiB instead of 32 on 2 GiB (`VELLEV_MAX_BODY_BYTES` exists). A client sending more gets a 413 that must say: "this node takes writes of at most 8 MiB; send your rows in smaller requests". Nothing is lost, but clients that send large batches must change. **It is no fix by itself:** one sender still killed today's code at 8 MiB.

**(c) Keep the published search index on disk, not in memory.** The text index is about two thirds of what a row costs, so a node might hold two to three times the rows. Much the largest job: a new on-disk format for the text index, and new search, merge and load paths over it, with old data to carry across. It moves the limit and does not remove it, so (a) is still needed.

**Recommended: (a) with (d) if 2 GiB nodes must be offered, holding about 100,000 rows; otherwise say that this load needs 4 GiB or more, with (a) there. (c) only if rows per node matters enough.**
