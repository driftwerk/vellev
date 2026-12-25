# DW-1214: read copies and a large unflushed backlog

For review. No product code has been changed.

## Measured

A 2 GiB node restarted on 250 MiB unflushed (bound 256 MiB), one tenant,
228,750 published rows, large writes. Harness: `measure/readcopy.py`; main at
`bf6168d6`, #347 at `b40e5c03`; GitHub runners. Peak anonymous memory in MiB.

| first request | main | #347 |
|---|---|---|
| write | killed | survives, 1817 to 1920 |
| read | survives, 1705 to 1856 | survives, 1713 to 1861 |
| warming | survives, 1753 to 1915 | survives, 1722 to 1892 |
| read, then write | **killed** | **killed** |

"Read, then write" comes from one job so far (3 starts of 3 on each).

Not measured: many small waiting writes at the full bound, a checkpoint with a
long list of logs to replay, several tenants at once, two nodes.

## Cause

The copy a read opened is dropped only after the writer has finished opening
(`vellev-node/src/lib.rs`, `followers.remove` after `get_or_try_init`). While
the writer replays the backlog, the node holds it twice. That it is the copy
that tips it over is read from the code and from the write-only arm surviving;
the heap was not dumped.

Warming opens a whole copy before it knows its size, then drops it if it is
over the memory setting (832 MB built against 512 MB).

## Proposed, in order

1. **Let the copy go before the writer replays.** When a writer starts to open,
   forget the tenant's copy, and make a copy still being opened either finish
   first or be given up. Reads then wait for the writer, which they already do
   when there is no copy. Cost: reads of that tenant wait for the open, a few
   seconds here, where today an old copy answers them.
   Failing test first: the `readwrite` arm here, and in `vellev-node` a test
   that no copy is held while a writer replays.
   Risk: the write-only open already peaks at 1920 MiB, so there is little room,
   and freed memory may not return to the system in time. Measure before
   calling it enough.
2. **Make a copy's open cheaper.** It keeps every decoded log until all are
   applied. Fetch by bytes and apply in runs, dropping each log, as #347's
   replay does without its lots. This widens the margin for reads and warming.
3. **Warming: size first.** Skip a tenant whose checkpoint and waiting logs,
   by the store's file sizes, are over what is left of the budget. The estimate
   needs a factor from stored to in-memory bytes, to be measured.

Held back: refusing a read with "try again". A read alone was not killed in any
run, and with nothing writing, nothing would end the refusal. If two nodes or
many tenants show a copy that cannot fit, send the read to the holder, or open
the writer so that it flushes.

## Open questions

* May reads wait for the writer's open (step 1), or must an old copy keep
  answering them?
* Step 1 touches the code #347 changes. Put it in #347, or after it?
