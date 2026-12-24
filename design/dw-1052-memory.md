# DW-1052 design: bound what builds take, and what one tenant may hold
Draft 2 for review. No product code yet. Code read at `8c82fee1`.

## Measured (run 51670572868, one run each, `main` plus counters, 2 GiB, one sender)
| | 8 MiB bodies | 30 MiB bodies |
|---|---|---|
| Killed after | 98 s | 32 s |
| Finished text index, at the last count | 497 MiB, 282,135 rows (≈ every acknowledged row, once) | 197 MiB, 122,010 rows |
| Rows in unfinished indexes | 22,875 | 63,268 |
| Text allocations in the last dump | 534 MiB (finished then 454) | 412 MiB (finished 196) |
| So, being built (difference) | ≈ 80 MiB | ≈ 216 MiB |
| Merge / flush row allocations | 316 / 152 MiB | 106 / 191 MiB |
| Tenant's gauge (budget 512) | 805 MiB | 467 MiB, 2 s earlier |

At 8 MiB what is already published is most of it: bounding builds alone only delays the kill. At 30 MiB builds landing together matter. **Both bounds are needed.** The counters and dumps are up to 2 s apart. Vectors-supplied writes were not profiled.

## How much one tenant can hold (estimate)
Published rows cost ≈ 2.9 KiB each here (text index 1.8, the row and the rest ≈ 1.1; 940 bytes of text a row, 1536-dim vectors on disk). Room = hard line 1,741 − baseline 30 − unflushed 256 − a flush ≈ 350 − one merge build of 217 to 547 MiB = **560 to 890 MiB, about 200,000 to 300,000 rows**, less whatever freed pages are not returned. One sender writes that in 1 to 2 minutes. **Beyond it, 2 GiB is not enough: this needs a bigger node**, and the pass bar's "writes still going through" cannot hold for 5 minutes on one tenant.

At the limit a write that adds rows gets a new, not-to-be-retried error (proposed 507, `tenant_full`): "this node has no room for more rows of tenant X (it holds N); delete rows, or use a node with more memory". Deletes and reads go on. **This changes behaviour and needs a yes.**

## The design: one ledger, computed from what is known, not from `anon`
`room = hard line − baseline − tenants (published + unflushed, asked of the state at adoption, not the last sweep) − reservations`. `anon` stays as the last backstop; counting it in the sum would count a running job twice.

1. **Whole peak, once.** A job reserves rows, index and vectors before it starts and never asks for more while holding. A merge that gathers more than it reserved is given up.
2. **A flush can run.** A flush pool apart from everything else, sized for the early flushes at once (2) plus one. Merges, writes and the cleaner cannot use it. A flush holds no reservation while it waits and waits only for another flush's, which needs nothing more to end. A merge must not wait for the building lock while a flush that holds it waits for the pool: the separate pools make that so. A flush still waits on the locks it waits on today.
3. **Too big a job.** A merge whose estimate is over what could ever be free is not planned (as `merge_cap_short` today), counted and logged; segments stay more numerous. It never waits. It is skipped, not run alone or in pieces: building in pieces changes the segment format. One merge builds at a time on a node this size.
4. **Release** is a guard moved into the blocking work, as `FlushShare` and `MergeBuild` are, so error, cancel and panic release it, and an async caller going away does not release early.
5. **Opens and restores.** An open reserves from the log it must replay and the segments it loads (#332's charge). Restore and `restore_from` hold a second state and are reserved or refused. **Backups (DW-1123's limit): not yet read; to be settled before this part is built.**
6. **Slowing before the line.** A write is admitted only while its rows fit beside the flush pool, which is reached well below the line; else the retryable 429 there is now, with a longer wait the nearer the tenant limit.
7. **Freed pages** (measured: up to 0.9 GiB; returned at once, the gap was 81 MiB): after a build ends the allocator is asked to purge, and before anything is refused on `anon`. Cost to measure.
8. **#332** counts a tenant's load cost beside its estimate: the ledger uses that figure. **#334** keeps a busy tenant at the line: unaffected, and with a tenant limit it should matter less.
9. **Swaps and copies.** A merge holds old and new indexes: the old are inside the tenant's figure, the new inside its reservation. A read copy beside a writer is summed with it, and counts.

## Not proposed now
Sharing row properties (the row "copies" largely become the published segment; the dumps do not split source from copy). Any cap on `VELLEV_MERGE_BUILD_BYTES` by default (a quarter of the line would stop merges reaching the clustered size).

## Cost to write speed (none measured)
Admission is one sum per write. Merges held back: more segments, slower search. One build at a time: flushes and merges may queue, writes get 429 sooner. Purging: CPU. Each part is measured by instruction counts, the production-sized load and the burst.

## Saves, against the last dumps
Ledger: the build overlap (≈ 80 to 216 MiB of text index, plus running flush and merge work) is bounded, not removed. Tenant limit: stops growth at about 300,000 rows. Purge: the unreturned pages. #342: the cleaner.

## Order, each with a failing test first
1. #342. 2. Tenant limit (the refusal). 3. Flush pool and ledger. 4. Purge. **Proof:** every burst case (8, 15, 30 MiB; vectors to be made and supplied; one sender then several), 5 minutes each: no kill, no acknowledged row missing, refusals counted and only as above.
