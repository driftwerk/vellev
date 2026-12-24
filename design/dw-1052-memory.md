# DW-1052 design: what one tenant may hold, and what builds may take
Draft 3, checked independently; its findings are in below, and what they leave open is listed at the end. No product code. Code at `8c82fee1`. One run each (51670572868, 2 GiB, one sender, vectors to be made): a direction, not a limit's exact size.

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
Keeping the index out of memory is a far larger change. **Proposed: refuse its writes at a stated size**, in bytes of the tenant's resident figure (published + unflushed; bytes, not rows, so it holds for any shape, and for heap vectors where there is no cache directory). At 2 GiB, provisionally **600 MiB** (about 200,000 rows of this shape): 1,741 − 30 baseline − a flush ≈ 350 − a merge ≈ 550 − slack for freed pages. The answer is new and not to be retried (proposed 507 `tenant_full`): "tenant X holds as much as this node has memory for; use a node with more memory". **Deleting may free nothing:** a segment is rewritten for its dead rows only once half are dead, and full segments get no size merge, so a tenant that deletes 30% evenly stays refused. The message must not promise otherwise; the rewrite threshold at the limit is to be decided, and the rewrite must fit the merge room (reserved today at twice its peak). **It changes behaviour and needs a yes.** **Several tenants** share the room: published data of tenants each under 600 can fill it, and no flush will free it. Idle tenants are let go first; if none can be, the answer is the same final refusal, not a retry that can never succeed.

## 2. Limits on builds, in bytes, flush and merge apart
**Flush: its room is taken when the write is accepted.** One budget for everything. A write is admitted only if `tenants + rows and live index of every write admitted and not yet applied, this one included + flush peak of all of those and of everything unflushed` fits under the line less the merge room. A flush therefore never waits for memory, nor does the flush a merge or a curve commit makes first: it is already paid for. No pool, so no flush can starve or deadlock on another. A stuck upload keeps its rows and their room, and writes are refused (429, as now). An abandoned build keeps its share until it ends, so a retry must not start a second build beside it. **Not yet covered, so "no flush ever waits" is not proven: rows replayed at an open are counted without being admitted**; an open has to reserve them before it replays, or be refused.
**Merge: whole or not at all, never waiting.** Before it is planned it reserves its whole peak: the gathered rows and the new index and vectors. The old ones it holds beside them are already in the tenants' figure, so both are counted. Too big for what is free: not planned, counted and logged, tried again at the next plan; segments stay more numerous. One that gathers more than it reserved is given up. One merge at a time at this size. No default cap on `VELLEV_MERGE_BUILD_BYTES`: a quarter of the line would end clustering; **a tight room has the same effect, and that is a cost to measure.**
It never queues at the merge gate. Stopping a merge at the line can also let its tenant go.
Reservations are guards inside the blocking work: released on error, cancel and panic. Writes slow before the line because the flush room is reached first.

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
Opens and replays, `restore` and `restore_from` (a second state), backups (DW-1123's limit, **not yet read**), request bodies. #332's load charge is part of the tenant figure; #334 (keep a busy tenant at the line) is unaffected. A read copy beside a writer counts. Freed pages: purge after a build and before refusing on measured memory (cost unmeasured).

## To measure before the sizes are set
Three runs of each case, with supplied vectors and 15 MiB bodies; longer and shorter text; each build's reserved bytes against what it took; the tenant figure against the heap (it looks low); merge sizes with and without the limit; the line sampled every 100 ms.

## Proof
Every burst case, one sender then several, at least 5 minutes: never killed, no acknowledged row missing, every refusal one of the two above. One tenant at full speed will reach its limit within minutes: "writes still going through" cannot hold for it at 2 GiB.

## Open, to be settled before any code
1. Admission of rows replayed at an open and at a restore.
2. What a tenant at its limit can do to get room back, and the rewrite threshold there.
3. The limit's size (see what to measure), and whether a 2 GiB node is simply too small for this shape: if so, the finding is "this needs a bigger node".
