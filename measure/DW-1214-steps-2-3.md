# DW-1214: design for steps 2 and 3

For review. Nothing here is built. Line numbers are those of `22cea475`; files
are in `crates/vellev-storage/src` unless said otherwise. What these steps save
in memory is **read from the code, not measured**.

Step 1 removes the second copy of a tenant when a writer replays. It does
nothing for a read or a warm-up alone, which hold one copy, and which reached
1,940 and 1,969 MiB of 2,048 at 380 MiB unflushed (run 51766615614).

## Step 2: open a copy without keeping what it has applied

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

### What it does not do

The copy's final size is unchanged: it holds every unflushed row. If one copy
alone does not fit, step 2 does not save the node.

### Test, shown failing first

In `vellev-storage`: a partition with many logs and a small part size; hold the
first apply (the `replaying` hook) and count the logs fetched. Now all are;
after, no more than the window. And the copy loaded in parts equals one loaded
whole, with and without a checkpoint that replays logs.

## Step 3: warming asks the size first

### What happens now

`warm` (`vellev-node/src/warm.rs:136`) stops by what copies already take, and
takes the next to need as much as the largest so far (`150`). The first copy is
opened whatever its size, and dropped afterwards if it is over the budget
(`171-181`).

### Change

1. A new function, `size_to_load(committed)`: the walk back, with a `Lean` of a
   small limit so that it holds little, adding the stored size of each log, then
   of each file the checkpoint lists and of its replay logs (`Blobs::size`).
2. `warm` opens a copy only if `resident + size * factor <= budget`; otherwise
   it passes the tenant over (and goes on: a later one may fit), with a log line.
3. A store that cannot say a size: the tenant is passed over. Warming is only a
   head start.
4. Only warming asks. A read does not.

The walk fetches the logs once more than a load would. **The factor is not
known**: stored bytes to resident bytes has to be measured, for text and for
vectors, before a figure is chosen.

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
