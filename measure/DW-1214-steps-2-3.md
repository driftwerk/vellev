# DW-1214: design for steps 2 and 3

For review. Nothing here is built. Line numbers are those of `22cea475`; files
are in `crates/vellev-storage/src` unless said otherwise. What these steps save
in memory is **read from the code, not measured**.

Step 1 removes the second copy of a tenant when a writer replays. It does
nothing for a read or a warm-up alone, which hold one copy, and which reached
1,940 and 1,969 MiB of 2,048 at 380 MiB unflushed (run 51766615614).

## Step 2: open a copy without keeping what it has applied

Agreed by Desk, **not to be built** until run 51824030711 is read and #347's
replay is settled: this moves that loop.

### What happens now

A copy's first load (`Follower::open_through`, `partition.rs:1741`, then
`advance_reusing`, `1298`) walks back from the head with no `Lean`, so it keeps
**every decoded log** until all are applied (`1336`, `1368`). A checkpoint's own
logs to replay are all fetched at once (`1590`). `apply_together` borrows the
logs (`state.rs:4345`), so the state and the logs are both in memory at the end.

The writer's replay in lots (`replay_in_lots`, `2331`) does not: its walk trims
what is past a limit, it fetches ahead only `lot_bytes / 4` of stored bytes (64
logs at most), and it drops each run as it is applied.

### Change

1. Move that loop (walk with `Lean`, sizes, fetch ahead, decode, `replay_runs`,
   the checkpoint's `rewound` and `reached`) into a function on `Partition`,
   with one hook called after each run.
2. The writer's hook builds a lot, as now. A copy's does nothing: it cannot
   upload, so its rows stay in its state.
3. `Follower::open_through` takes the part size; the node passes what the writer
   gets (`lib.rs:4840`: the unflushed bound / `LOTS_OF_THE_BOUND`). With no
   bound, the load is as now.
4. Only the **first** load changes (an empty, unpublished partition). Catching
   up and reloading after a checkpoint stay as they are.

### A part that fails to fetch or decode halfway

* **Nothing half-loaded is published.** The partition being loaded is local to
  `load_through`; an error returns before a `Follower` exists, so no reader can
  see its state. The fetches still running are aborted as they are dropped
  (`Spawned`), and the state is freed.
* **A waiting writer must wait for that freeing.** Today the copy's freed
  signal is attached only after a load succeeds (`reading.rs`, `following`).
  Step 2 attaches it before the load begins, so a failed half-load is waited
  for like a copy.
* **A waiting reader gets a clear answer.** Today the caller whose attempt
  failed gets the error, and the next one queued on the same entry loads again
  from the start: with a corrupt log, each repeats the load in turn and waits
  for those before it. Step 2 gives the error to every reader already waiting
  on that attempt. A reader that asks afterwards makes a new attempt. The error
  is the one a failed open returns now.

### What it does not do

The copy's final size is unchanged: it holds every unflushed row. If one copy
alone does not fit, step 2 does not save the node.

### Test, shown failing first

In `vellev-storage`: a partition with many logs and a small part size; hold the
first apply (the `replaying` hook) and count the logs fetched. Now all are;
after, no more than the window. And the copy loaded in parts equals one loaded
whole, with and without a checkpoint that replays logs.

A log that cannot be fetched, and one that cannot be decoded, each past the
first part: the open fails, readers waiting together all get the error after
one load (now each loads in turn: fails first), and the freed signal closes.

**The writer's replay is the same after the move.** Written and passing on the
code before the move, then run unchanged after it: on one history with a
checkpoint and many logs, the same number of lots, the same files uploaded, the
same committed state, and never more logs fetched ahead than the window. The
existing `open_in_lots` tests also stay as they are.

## Step 3: warming asks the size first

### What happens now

`warm` (`vellev-node/src/warm.rs:136`) stops by what copies already take, and
takes the next to need as much as the largest so far (`150`). The first copy is
opened whatever its size, and dropped afterwards if it is over the budget
(`171-181`).

### Change

1. A new function, `size_to_load(committed)`, which **fetches no log**: the
   coordinator names the commits and their heads (`commits_after`), back to the
   newest checkpoint; the checkpoint alone is fetched, for the files it lists;
   the store is asked each file's size (`Blobs::size`). Where the coordinator
   cannot name them all, the tenant is passed over.
2. `warm` opens a copy only if `resident + copy + while_opening <= budget`
   (both below); otherwise it passes the tenant over (and goes on: a later one
   may fit), with a log line.
3. A store that cannot say a size: the tenant is passed over. Warming is only a
   head start.
4. Only warming asks. A read does not.

**Cost, for a tenant with L logs after its checkpoint, whose checkpoint lists
S files and replays R logs** (from the code, not measured): the coordinator is
asked for the commits in windows, a number of queries that grows far more
slowly than L; one fetch of the checkpoint; and L + S + R size requests, asked
at most 64 at once. No log bytes move. A load that follows fetches them as it
does now. A walk like a load's would instead fetch all L logs twice.

### What was measured

Run 51841400051, on `22cea475`. `copy_resident` is
`vellev_tenants_resident_bytes` on a node that only reads.

| | stored | `copy_resident` | ratio |
|---|---|---|---|
| text, 61,000 published rows | segment 61,976,050 | 135,421,512 | 2.19 (2,220 a row) |
| text, each further 61,000 unflushed | log 62,952,794 | 133,468,000 | 2.12, both times |
| vectors, 45,750 rows in the segment and 15,250 replayed from a log | segment 3,934,550, vectors 281,454,036, and that log | 131,552,152 | see below |
| vectors, each further 15,250 unflushed | log 95,282,196 | 103,149,912, then 107,540,824 | 1.08, then 1.13 |

In the vector run only three of the four "published" writes were flushed: the
vectors file is 45,750 x (6,144 + 8) bytes and a 36-byte header. An earlier
version of this design took it for 61,000 and said a vector row took 2,157
bytes: **that was wrong**. Taking the replayed write at what each later write
added leaves 24 to 28 million bytes for the segment, **about 530 to 620 bytes a
row**. That is derived, not measured by itself. That the text run flushed all
four is read from its bytes a row (1,016 in the segment, 1,032 in a log).

### What a published row holds

A segment's size is the sum of separate terms (`state.rs:3126-3128`), so **the
costs of text and of vectors add up**:

* each row: 224, then for each property its name, 80 and twice its text
  (`state.rs:1562-1597`, `object_bytes`);
* its vector's values, four bytes a dimension, only where they are held in
  memory: none where the file is mapped from local disk (`column.rs:431-440`,
  `partition.rs:1046-1060`), and eight bytes for where it starts;
* its vector index: a code of about a bit a dimension, its factors and its
  place, and the centroids (`state.rs:1551-1560`, `clustered.rs:1322`);
* what filters walk (`state.rs:1194-1204`).

### The estimate

    copy = 2.2 x bytes of the logs to replay
         + 2.2 x bytes of the segment files
         + 1,000 x rows the checkpoint lists
         + bytes of the vectors files, on a node that cannot map them

* The two published terms are **added**. The first stands for the text, the
  second for what a row takes whatever its text: 224, its properties' names,
  its vector's code. Against the figures it is high: 3,240 a row for the text
  run (2,220 measured) and about 1,190 for the vector rows (530 to 620
  derived). Too high only passes over a head start.
* 1,000 is chosen, not measured: 224, four properties at about 90 and a code of
  4,096 dimensions come to about 1,100.
* The checkpoint lists each segment's rows (`SegmentMeta.rows`,
  `format.rs:179`), so this costs no further request.
* **One factor for logs, the text figure.** Sizes do not say what is in a log,
  and text needs twice what vectors do.

### While it opens

**`copy_resident` does not cover the peak of an open.** It is what the copy
holds afterwards. While opening, the node also holds, at least:

* the checkpoint's files as fetched, all segments at once, until each is
  decoded (`partition.rs:1543-1567`);
* after step 2, the logs fetched ahead and the run being applied: stored bytes
  up to the part's quarter or one whole log, whichever is more, and the same
  decoded.

So step 3 adds:

    while_opening = bytes of the segment and index files
                  + 3.2 x the larger of (part / 4, the largest log)

3.2 is the stored bytes (1) and the same decoded (2.2). The walk has all these
sizes. With logs of 95 MB as here, the second term is about 305 MB. **This
allowance is read from the code and not measured**; step 3's memory runs must
show a warmed node's peak before it is trusted. Without step 2 an open holds
every log and the allowance does not apply.

### Limits of the figures

* One run, one made-up data shape for each kind: rows of 940 characters of
  text, or of 12 characters and a 1,536-dimension vector. Short rows with
  small vectors, many indexed properties or very long text may differ.
* `copy_resident` is the node's own reckoning, the one warming's budget is held
  against, not measured process memory. Vector files the node maps are not in
  it.
* **A row with both text and a vector was not measured.**
* **Many short unflushed rows may be counted too low.** By the code a row takes
  over 300 bytes however short it is, while its place in a log may be under a
  hundred, so 2.2 x the log would fall short. The walk knows no row count for a
  log. Not measured.
* Many properties a row, or vectors over 4,096 dimensions, can pass 1,000.

### Test, shown failing first

**Memory runs, without which step 3 is not trusted.** Each shows the peak of a
warmed node against the estimate, for: rows with both text and a vector; many
short rows, unflushed and published; and a node that cannot map vectors.

In `vellev-node`: a warm list naming a tenant whose backlog is over a small
memory setting, and one that fits. Only the second is opened
(`opens().copies`), and a read of the first is answered.

## Two nodes

Each step is per node. A node that only reads holds a copy and is helped by
steps 2 and 3; the writer's node by step 1.

## For you to decide

**A read of a tenant whose one copy does not fit.** The ticket allows a clear
"try again" that ends. Refusing for memory would not end by itself: a read takes
no lease, so nothing flushes the backlog until a write comes. The choices:

* **a.** Build step 2, measure, and leave reads as they are if the spare is
  about 100 MiB or more. (What I propose.)
* **b.** If it is not: have such a read start the writer, which replays in lots
  and flushes, and tell the read to try again. It ends, but breaks "a read never
  takes the tenant's lease".
* **c.** Refuse with `Retry-After` and no lease: simple, but it ends only when
  something else writes.
