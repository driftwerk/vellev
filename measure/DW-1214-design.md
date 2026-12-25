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

## Step 1: let the copy go before the writer replays

Its own change under DW-1214, built on #347's next head. Line numbers are
`b40e5c03`'s and will move. `lib.rs` and `reading.rs` are in
`crates/vellev-node/src`. Reads wait for the writer's open.

### a. When the copy goes

In `Inner::opening`, after `coordinator.acquire` has returned a lease
(`lib.rs:4662-4666`) and renewals have started (`4684`), before the writer is
opened (`4709-4725`), and only for `lost == false` (`open_lost` replays
nothing). If another node holds the tenant, `acquire` returns `Held` and the
function returns at `4667-4672`: the copy is not touched.

Under the node's lock, in one step: mark the tenant "replaying", and take its
entry out of `followers`. The mark belongs to a guard held by `opening`; its
`Drop` removes it and wakes whoever waits. It is not the `Outcome` channel:
only the first caller to announce gets one (`lib.rs:2391-2397`), so an init
retried by a second caller after a failure (`3949`) would replay unmarked.

The `followers.remove` after the open (`lib.rs:3951`) stays.

### b. Requests that still hold the copy

A `Reader` holds `Arc<Followed>` (`reading.rs:60-77`). Today one request can
hold it while its text is embedded (`api.rs:1237`, `1365`), for 10 s by default
and up to 120 s (`vellev-embed/src/embedder.rs:39`, `44`). Steady text searches
could then make every write give up.

**Step 1 embeds with no copy held** (`nearest` and `hybrid`, `api.rs:1224`,
`1358`). The embedding's settings are in the tenant's state, so it takes a
reader twice:

1. Take a reader, copy out the collection's `Embedding` and the `Arc` of the
   embedders (`reading.rs:149-159`), drop the reader.
2. Embed.
3. Take a reader again with the same freshness and search.

The second take is not a second query: a new node method takes it without
`admit` (`reading.rs:264`), and carries over what `worked` noted, so that
`unread` (`339`) still counts right. If the collection's `Embedding` differs
at the second take (dropped and made again meanwhile), answer a retriable 503
rather than search with a vector of another model. `hybrid`'s fall back to
words when embedding fails is kept.

What can then still hold a copy: a wait for a read turn (500 ms by default,
`config.rs:112`), the search itself, `refuse_unembeddable`'s short look, and a
catch-up under way.

The writer keeps a `Weak<Followed>`, drops the entry, and waits until it can no
longer be upgraded: woken by `Drop` on `Followed`. **At most 15 s**, with the
lease renewing meanwhile. No new request can get the old copy, so holders only
drain, and steady reads cannot keep a write out: reads arriving after the entry
is dropped wait for the writer.

When the time is up the writer does **not** replay: it puts the entry back in
`followers` (nothing else can have taken its place while marked), releases the
lease and fails the open with a retriable 503 and `Retry-After`. The node is
then as it was. The client counts `unavailable` as having had no effect
(`vellev-client/src/lib.rs:236`) and sends the write again.

**Giving up is visible:** a counter of opens given up, and one `warn` line with
the tenant, how long it waited, and whether a request held the copy or it was
still being opened.

Freed is not the same as returned: the allocator may keep freed pages for some
seconds. How much that costs the peak is to be measured; no purge is designed
until it is.

`reading.rs:417-420` must change: `caught_up` calls `copy_of` while it still
holds `followed`, so it would wait for a writer that is waiting for it. It drops
`followed` first.

### c. A copy still being opened

The writer waits for it; it is never cancelled. Under the same 15 s and the same
give-up as (b). "Still being opened" is an entry whose cell is empty while
`asking > 0` (`reading.rs:380-381`, `inner.asked` at `392`, which gains a
wake).

No second copy during the replay: the mark is checked under the node's lock in
two places.
1. `copy()` (`reading.rs:375-383`), before it makes an entry. This covers reads,
   `current_copy` (`321`), `caught_up` and warming (`warm.rs:165`), including a
   read that passed `writer_opening` (`267`) before the mark was set.
2. The cell's init (`following`, `reading.rs:457`), before it loads: a failed
   init is retried by the next caller of the same cell, which would otherwise
   open a second copy from an entry already taken out.

A marked tenant makes a read wait and then start again from the writer path, and
makes warming pass it over.

No deadlock: the writer waits for copies; a copy's init waits for no writer. It
asks the coordinator, the store and the decode slots (`reading.rs:462-477`),
never `writer_opening`. The writer holds no lock and no decode slot while it
waits.

### d. When the open does not succeed

Error, panic, cancellation and lost lease all drop the guard, so the mark goes
with them. The opening runs on its own task to its end even if callers leave
(`lib.rs:3945-3965`). Afterwards there is no writer and, unless given back in
(b), no copy: the next read opens one.

**A read waits at most 25 s a try**, then gets `503 unavailable` with
`Retry-After: 15`, and opens no copy. The same bound replaces today's unbounded
wait in `writer_opening` (`reading.rs:445`).

Why these figures. The Rust client gives a try 30 s and has 4 tries
(`vellev-client/src/lib.rs:370-372`), so a longer server wait only turns into a
client timeout. It waits what `Retry-After` says, up to 60 s
(`schedule.rs:44-48`, `170-189`). With one address:

| | longest open a read survives |
|---|---|
| today, a read with no copy (4 client timeouts of 30 s) | about 121 s |
| 25 s and `Retry-After: 15` | about 145 s (4 x 25 + 3 x 15) |

So the default client is not less patient than today. Two things do get worse,
and the release notes say so: a read that a stale copy answered at once now
waits, and a caller with no retries, or a time limit over 25 s, gets a 503
where it used to get a late answer. The open measured here took 13 to 16 s,
including the node's start; larger tenants were not measured.

A lease lost part way is only acted on when the replay ends
(`lib.rs:4726-4744`), so until then reads get the 503.

### e. No read goes back in time

A copy shows what was committed when it last caught up. The writer loads the
`committed` that `acquire` returned with its lease, and nothing is committed by
another node while it holds the lease, so that state is at or after anything any
copy of this node showed.

* Eventual: from the writer once held (`reading.rs:268-273`), else 503 after
  25 s. Never from an older copy while the tenant is marked.
* Strong: the writer path checks generation, incarnation and position
  (`reading.rs:280-291`).
* After a failed open: a new copy loads what is committed then, at or after the
  old one. A copy given back in (b) is the same one, and a strong read catches it
  up as today (`298-300`).
* A read already holding the old copy answers from it. It began before the open,
  and the writer cannot commit until it has finished (b).

### f. Several tenants at once

Step 1 removes only the doubled copy of the tenant whose writer is opening. It
does **not** cover: copies of other tenants held during the replay (up to 64, 16
of them warmed), copies of other tenants being opened, or two writers replaying
at once. None of that was measured.

### Release notes (`docs/releases.md`)

> While a node opens a tenant to write to it, reads of that tenant on that node
> now wait for the writer; before, a copy opened earlier answered them. A read
> that waits 25 s gets `503 unavailable` with `Retry-After: 15`, which the Rust
> client waits and retries. A write can get the same 503 if a read still holds
> the tenant's copy after 15 s; send it again.

### Tests

`crates/vellev-node/tests/open_wait.rs`:

* `no_copy_is_held_while_a_writer_replays` (written; fails today).
* A write after a give-up: hold a `Reader`, open the writer with a short bound,
  see the 503 and the counter; drop the reader; the next write succeeds.
* Reads waiting across a failed open: they are answered from a new copy, and a
  second caller's retried open does not let a copy open beside its replay.
* The copy stays when another node holds the lease.
* A copy still opening when the writer starts.
* A read that waits past its bound gets the 503 and opens no copy.

In the API's tests: a text search whose embedding is held open does not hold up
a write.

### Pass mark

`readwrite` survives 3 of 3 on both large jobs at 2 GiB, with no acknowledged
row missing (the harness does not check rows yet: to be added), and reads of the
tenant wait no longer than the writer's open. The best case is the write-only
peak, 1,920 of 2,048 MiB at worst so far: about 128 MiB spare. Under about
100 MiB spare will be reported as such.

## Later, separate changes

2. **Make a copy's open cheaper.** It keeps every decoded log until all are
   applied. Fetch by bytes and apply in runs, dropping each log, as #347's replay
   does without its lots.
3. **Warming: size first.** Skip a tenant whose checkpoint and waiting logs, by
   the store's file sizes, are over what is left of the budget. The estimate
   needs a factor from stored to in-memory bytes, to be measured.

Held back: refusing a read with "try again" for want of memory. A read alone was
not killed in any run.
