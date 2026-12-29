# DW-1170: a second 2 GiB memory run. Rules written before it is run

A design on paper: no harness code for it exists yet. It does not repeat run
52554990961 or change that run's rules (`DESIGN.md`). Once this run starts,
neither the load nor the rules below change.

## Why the first run was not a pass

Run 52554990961 (main 81107d26 against dcb956d0) was NOT A PASS in all three
arms. In the 12 runs of the two throttle arms, anon passed 1,741 MiB between
12.1 and 27.9 s, before the throttle at 60 s. Writes were first refused at the
memory line between 6.4 and 7.5 s, and almost all were refused from then on, so
the throttle met a node that was hardly writing.

## What that run's samples say

- Memory at the first sample, with 64 tenants open and the local model loaded:
  792 to 845 MiB (18 runs).
- While the first rows came in, anon rose by about 12 MiB per 1,000 rows (from
  about 820 MiB at 4,000 unflushed rows to about 1,450 MiB at 55,000, at 4.4 s).
  That is an average; early on it was nearer 20.
- It did not come back after a flush. In `line60` the unflushed rows fell to a
  few thousand by 4 s while anon stayed.
- The six `line60` runs, which refused writes from 1.1 to 1.5 s, accepted 33,600
  to 38,430 rows, peaked at 1,299 to 1,331 MiB and settled (median from 90 s) at
  1,232 to 1,284 MiB.

So the load must be bounded by the rows it leaves behind, not only by how many
bytes are in flight. Under about 33,000 rows, the samples put the peak under
about 1,330 MiB before any batch held on the store is added. The write line is
1,536 MiB (75% of 2 GiB, 1,610,612,736 bytes); the sum against it is below.

## The load

As `DESIGN.md` (one node, 2 GiB, no swap, 3 CPUs, `VELLEV_MEMORY_MB=512`, hard
line 85%, MinIO behind the proxy, 64 tenants, 150 s), but:

- **Small writes throughout.** Each tenant sends one batch of 1 row every 2 s,
  one request at a time: about 4,800 rows in all.
- **One large write under the throttle.** At 60 s, or as soon after as all 64
  have had a write acknowledged, tenants stop sending. Once no tenant's write is
  in flight, the throttle starts. Once the proxy is refusing, all 64 at once send
  one batch of 300 rows (about 1.4 MiB), again under the same request name until
  it is answered for good. Then each goes back to small writes. 19,200 rows.
- The embedding tenant writes once every 2 s, not as fast as it is answered.
  Searches stay at 5 a second.

About 24,000 rows in all, under the fewest a `line60` run accepted. About 90 MiB
of batches wait on the store at once, about a third of the node's unflushed bound
(256 MiB). All the rows together come to about 110 MiB, under half that bound, so
no early flush for size is expected.

## The sum against the write line

The held batches are 90 MiB. At two copies, the rows and the encoded log file,
they are 180 MiB. The two copies are **read from the code and not measured**
(`vellev-storage/src/partition.rs:3404-3433`).

| Memory before the held batches | anon, MiB | With 180 MiB | Margin to 1,536 |
|---|---|---|---|
| 14,000 to 30,000 unflushed rows, before any flush | 1,019 to 1,276 | up to 1,456 | 80 |
| The highest `line60` peak, rows and batches in flight included | 1,331 | 1,511 | 25 |

**What it takes to fail.** For limit 3 to fail, each held batch must cost more
than two copies by over 1.25 MiB (first row of the table) or 0.4 MiB (second).
Limit 4 adds nothing: the unflushed bound counts a batch once, whatever copies
are made of it, and the line writes are held at is the same 1,536 MiB, looked at
only as a write arrives.

**The smallest extra cost this run could detect** is about 0.4 MiB a batch over
two copies, and only if memory sits as high as the `line60` peak. From the top of
the first row it is 1.25 MiB, nearly a whole further copy. The first row's top is
from near 30,000 rows and this run has about 24,000, where the samples are nearer
1,200 MiB: then nothing under about 2.4 MiB a batch fails. So **limit 3 alone
does not rule out a third copy of a held batch**; limit 7 is there for that.

## The main reading: live allocations while the batches are held (limit 7)

Anon includes pages the allocator has freed and kept.
`vellev_allocator_allocated_bytes` does not: it is what the node's Rust code has
allocated through jemalloc and not freed (`vellev/src/metrics.rs:388`, the same
line at 81107d26 and dcb956d0). Each read of the metrics refreshes it first
and returns `stats.allocated`, not `resident`, which is where freed pages show
(`vellev/src/allocator.rs:47-53`, the same at both). So it is as fresh as the
harness asks: **every 0.1 s** here from the start of the pause until the throttle
ends, up to 10 samples in a second. Today `load.py`
asks once a second and drops this figure.

**What a held batch is, by the code.** The drafted rows and the encoded log file.
The request's body is read and dropped before the write (`changed.rs:43-51`), a
single node keeps no copy to send on (`server.rs:1013-1022`), and the batches are
dropped before the log is encoded (`partition.rs:3406`). Both go through jemalloc
(`main.rs:390`), as does the file as it is sent, which shares its bytes.

Its size, worked out from the code and jemalloc's size classes, **not measured**:

| Held for one batch of 300 rows | Bytes allocated |
|---|---|
| Each row drafted: vector 3,072; text of about 708 in 768; property map 640; its name 8 | 4,488 |
| 300 such rows, and the list of them (room for 512, about 57,000) | about 1.34 MiB |
| The log file, MessagePack with names (`format.rs:416`), about 3,880 a row, 1.17 million in all, in the 1.25 MiB class | 1.25 MiB |
| The batch, held twice | **2.59 MiB** |

So for 64 batches **two copies are 166 MiB**. A third copy is at least one more
log file of each, 80 MiB (rows again: 86; the body as sent: 96), so **three are
at least 246 MiB**.

- **Before:** the median of the samples in the 3 s before the throttle starts. At
  least 10. The pause lasts at least 5 s: all writers, the embedding tenant's
  too, have stopped and no write is in flight. Searches go on.
- **Held:** the median of the samples from when the proxy has refused a log put of each of the 64 tenants until 0.2 s before the span's end. The span ends when the first of the 64 large batches gets any answer, a 503 included, or when the throttle ends, whichever comes first. The 0.2 s is left out because the node counts a batch's rows shortly before it answers. Limit 6 uses the same samples.
  At least 10 for `change`, 3 for `main`. `main` holds each batch only for one
  round of store tries, 0.4 to 0.7 s in run 52554990961, so its reading may often
  not be taken.
- **The reading** is held less before. `unflushed_rows` must be the same in every
  sample from the first of "before" to the last of "held", so that no rows
  arrived and no flush ran; else it is not taken.
- **The limit is 205 MiB**, fixed now, for both builds: about halfway between 166 and
  246.
- **The floor is 125 MiB, for `change` only**, fixed now, halfway between one copy (about 83) and
  two. Kept pages are not why: they are not in the figure. It is there to show the
  reading saw what is known to be held. Under it, the spans were wrong, or not
  all was held, or as much was freed meanwhile, and **the arm is NOT A PASS**.
  `main`'s reading is reported and has no floor.

`main`'s reading is quoted when it can be taken. If `main` is over the limit too,
`change` is not blamed for it. If `main`'s is not taken, the limit holds for
`change` all the same, and nothing is said about one build against the other.

**No noise figure.** Run 52554990961 has no sample of this figure, so how much it
moves by itself is not known. Whatever else is live is counted: the buffers of 64
open requests, and a merge if one runs, which no sample shows. Outside jemalloc
are what C libraries allocate, as the local model's onnxruntime does
(`allocator.rs:32-35`; its tenant is paused), and the kernel's socket buffers,
which are not anon. Neither holds a batch while its put waits to be tried again.
Small freed objects waiting in a thread's cache are still counted; the log files
are too large to be cached. So a reading a little over 205 may be buffers and not a copy, and the
arm is then NOT A PASS. A reading under 205 can hide part of a copy: up to
39 MiB over the two.

## What the retry adds, on `change` (limit 6)

On the same figure and the same held span, cut in two: **the highest sample after
its first second, less the highest within its first second.** At least 4 samples
in the first second and 15 after it (10 and more are there to be had at 0.1 s),
`unflushed_rows` unchanged. **The limit is 40 MiB**, fixed now: halfway between
nothing added and one further copy (80).

- Whatever the first copies cost is in both parts, so it drops out. Second tries
  mostly begin within the first second, and later ones after it. A single copy
  kept only by a second try may not show here; limit 7 is there for that.
- A copy kept by each try would add at least 80 MiB at each later one. Freed
  memory is not in the figure, so it cannot take what a try adds.
- How much the figure moves by itself in such a span is not known.

## Anon during the hold

Taken the same way from the cgroup's 0.2 s samples (the median before, the highest
while held), and quoted only: no limit or floor rests on it. It includes freed
pages the allocator kept, so held batches may fill memory the node already has.
In run 52554990961 the highest anon in the 10 s after the throttle started, less
the median of the 3 s before, with no large new write held, was -6 to +58 MiB.

## That the load reaches the retry

A 300-row batch is one commit and one log file, however large, put by `publish`
through `put_head` (`partition.rs:3433`, `6737`). The proxy refuses every log put
while it is on. The store client tries 3 more times; then `put_head` tries again
with the same bytes under the same key, for up to the shorter of 15 s and half the
lease (`partition.rs:6681`). So the 10 s throttle should see held writes land, and
the 30 s one see them given up and sent again. In run 52554990961 (210-row
batches) the throttle runs of `change` logged `a head file was not put; trying
again` 0 to 12 times each, and `main` never did.

By the code a further try shares the bytes and adds no copy. `main` holds the same
batches while the store client tries, 0.4 to 0.7 s, so at their most `main` and
`change` are expected to hold much the same; what differs is for how long.

**What the samples cannot show:** what many small commits cost, and what a
tenant reopened after the 30 s throttle costs. If either takes memory to the
line, the rules below decide: a FAIL if only `change` failed, NOT A PASS if
`main` failed the same limit. The load is not then retuned and run again under
these rules.

## Arms

| Arm | Throttle | Runs |
|---|---|---|
| throttle10 (inside the 15 s window) | 10 s | main, change, three times each, alternating |
| throttle30 (past it) | 30 s | the same |

Each arm is one job of at most 60 minutes.

## The stopped-merge point is left out

A merge is stopped at 85% of measured memory, and writes are refused from 75%. A
node still taking every write is therefore not at that point. Lowering the hard
line lowers the write line with it: in run 52554990961, `line60` refused writes
within 1.5 s and logged no stopped merge in six runs. The point was logged once
in all 18 runs (a change run of the 30 s arm), and not while the throttle was on.

So this run says nothing about the point where DW-1052 saw kills, and its report
says that. A PASS covers one held write of about 1.4 MiB for each of 64 tenants,
about 90 MiB in all, on a node away from the line. It does not cover more held
than that, or several writes queued behind a held one.

## Pass

Judged for each arm. PASS only if every one of the three runs of `change`:

1. is not killed for memory or started again, and is running when the load ends,
   after the row check and when removed;
2. reads back every acknowledged row;
3. has a peak of anon under 1,536 MiB over the whole load;
4. holds no write for memory or at the memory line
   (`writes_held_for_memory_total` and `writes_held_at_memory_line_total` stay
   0);
5. has all 64 large batches acknowledged before the load ends, and all 64
   tenants acknowledged in its final 30 s;
6. rises by no more than 40 MiB of live allocations after the first second of
   the held span (above);
7. holds its large batches in no more than 205 MiB of live allocations (above).

A failure of 1, 2, 5 or 6 is a FAIL whatever `main` did. 5 and 6 are not asked of
`main`, whose writers closing is the fault being fixed and which holds its
batches too briefly for 6. A failure of 3, 4 or 7 (7 as the next paragraph has
it) is a FAIL unless a run of `main` failed the same one; then the report says so and does not
blame `change`, and the arm is NOT A PASS. A FAIL stands even if a run also
proves nothing; both are reported.

For limit 7 alone, a reading over 205 and under 246 MiB is NOT A PASS and not a
FAIL: the sizes are computed, not measured, and it may be buffers. At 246 or more
it is a FAIL, unless `main` was over 205 too.

## A run proves nothing, and the arm is NOT A PASS, if

Either build:

- the proxy did not refuse a log put of each of the 64 tenants;
- there was not exactly one throttle of the asked length, or the load ended
  before it did;
- anon was 1,336 MiB or more when the throttle started (within 200 MiB of the
  write line), or any write had been held for memory by then;
- not all 64 had a write acknowledged in the 10 s before the throttle;
- the rows could not be checked, the node's state was not recorded, or the proxy
  itself answered 502 or 503 to anything but a log put;
- there are fewer than 100 memory samples, they do not cover the whole load (2 s
  at either end; a killed run's may end early), two are more than 2 s apart, or
  no peak was recorded.

And:

- (throttle10, `change`) no key was refused at least 4 times and then landed, or
  the node never logged `a head file was not put; trying again`;
- (`change`) the 64 large batches were not all sent and unanswered at the same
  time for at least 5 s of the throttle;
- (`change`) the reading of limit 7 is under the floor of 125 MiB;
- (`change`) the difference in limit 6 or the reading of limit 7 could not be
  taken;
- fewer than three runs of either build.

## Quoted with any result

Each run's peak of anon, anon when the throttle started and in the final 30 s,
the rise from the throttle's start to the highest point while it was on, the
reading of limit 7 and the same of anon, or why either was not taken, for
`change` the difference of limit 6, acknowledged rows, write statuses, leases lost, and tenants acknowledged after
the throttle. `main`'s peak is not set against `change`'s as a use of more memory
unless all 64 of `main`'s tenants were acknowledged after the throttle.

## To build before it can run

`load.py` (the two batch sizes, the pacing, the pause before the throttle, the
large write once the proxy refuses, when each large batch was first sent, and the time and status of every answer to it,
and each tenant's last acknowledgement before the throttle), `proxy.py` (which
tenants had a log put refused, and when first), `judge.py` and its tests (the
rules above and the readings), and the workflow (two arms). On both builds
alike, `load.py` reads `vellev_allocator_allocated_bytes` and `unflushed_rows`
together every 0.1 s, on a thread of its own, from the start of the pause until
the throttle ends, and once a second otherwise. The cost of reading is not
measured; the number of readings and the median time each took are quoted for
every run. Also the row check, using each batch's own first row and
count (today it takes every batch to be one size), with a test that mixed sizes
pass and that a dropped and an altered row are still caught.
