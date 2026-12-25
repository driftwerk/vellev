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
2. `warm` opens a copy only if `resident + size * factor <= budget`; otherwise
   it passes the tenant over (and goes on: a later one may fit), with a log line.
3. A store that cannot say a size: the tenant is passed over. Warming is only a
   head start.
4. Only warming asks. A read does not.

**Cost, for a tenant with L logs after its checkpoint, whose checkpoint lists
S files and replays R logs** (from the code, not measured): the coordinator is
asked for the commits in windows, a number of queries that grows far more
slowly than L; one fetch of the checkpoint; and L + S + R size requests, asked
at most 64 at once. No log bytes move. A load that follows fetches them as it
does now. A walk like a load's would instead fetch all L logs twice.

**The factor is not known**, and is to be measured apart for text and for
vectors before a figure is chosen.

### The run that would measure it

Run 51834252531 does not give it: it records unflushed bytes and peak
anonymous memory, not the files' stored sizes or a copy's resident size, and
its rows hold text and 1,536-dimension vectors together.

Needed, not started: one job on a GitHub runner, no 2 GiB restarts. For each of
two schemas, text only and vectors with next to no text, at two backlog sizes:
fill, sum the stored bytes of the logs and of the checkpoint's files, open a
copy with one read on a node with room to spare, and record
`vellev_tenants_resident_bytes`. The factor is resident over stored, for each
schema, with published rows and unflushed rows told apart by the two sizes.

### Test, shown failing first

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
