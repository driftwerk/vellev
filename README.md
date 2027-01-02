# vellev

A vector database written in Rust. Stateless nodes serve hybrid vector and
keyword search; object storage holds the data and a Postgres row per tenant
holds the commit pointer and writer lease.

Design: https://claude.ai/code/artifact/4a8d0a03-c431-4595-8810-c2b8e64787b6

## Layout

| Crate | Purpose |
| --- | --- |
| `vellev` | The node binary and its HTTP API: `vellev serve`, `vellev health`, `vellev openapi` |
| `vellev-api` | The bodies of the HTTP API's requests and responses |
| `vellev-client` | Rust client for the HTTP API |
| `vellev-core` | Shared types |
| `vellev-embed` | Turning text into vectors: a local model, Bedrock, or an HTTP endpoint |
| `vellev-index` | Vector and keyword indexes, filter engine |
| `vellev-node` | The tenants one node writes for |
| `vellev-storage` | Segments and manifests on object storage, commit coordinator |

## Develop

```sh
docker compose -f docker-compose.dev.yml up -d   # Postgres on 54329, S3 on 59090 (bucket vellev-dev), Weaviate on 58080
export VELLEV_TEST_DATABASE_URL=postgres://vellev:vellev@127.0.0.1:54329/vellev
export VELLEV_WEAVIATE_URL=http://127.0.0.1:58080   # the comparison with Weaviate
cargo test --workspace                           # Postgres tests skip when the URL is unset
cargo run -p vellev -- health --url http://127.0.0.1:8080
```

## Import from Weaviate

```sh
vellev import weaviate --from http://weaviate:8080 --to http://vellev:8080 --tenant acme
```

Copies every class (or each `--class`) into a collection of the same name, with ids and vectors, keeping progress in `vellev-import-TENANT.json` so a run that stops resumes. A node short of memory turns writes away for a while: the import waits as long as the node says and goes on, and stops only when one request is still being turned away after `--stall-secs` (15 minutes), saying each minute meanwhile that it is waiting. The Rust client gives a turned away request only its usual tries unless `Options::turned_away_for` says how long to wait, which a bulk writer should set. A class vellev should embed itself instead takes `--embedding CLASS=embedding.json`. `--created-as` and `--updated-as` keep Weaviate's object times as date properties, and must be the same on every run; `--per-second` limits the load on the source.

Writes made in Weaviate during the import are caught up at the end of
the run, and by every run after it, so an import can follow a Weaviate
that is still in use: run it again until writes move over, and once more
after. A class that has gained properties since is given them in vellev,
mapped as on a first import. One that no longer fits is refused, saying
why: a property of another type, vectors of another size or model, or
another distance. A property the class no longer has stays in the
collection, since vellev drops none and objects stored before still have
their values.

### What the import changes, and what it leaves

Beside each collection it keeps a ledger, a collection named
`vellev_imported_CLASS`: for each of Weaviate's ids it has accounted for,
when Weaviate says the object last changed, a hash of the object as the
import stored it, and a mark if the collection holds something else. The
rule is:

- An object is the import's while the collection holds, under an id the
  ledger has, exactly what the ledger's hash says. The import replaces
  and deletes only its own objects. One exception errs on the side of
  leaving: an object Weaviate deleted while the collection held
  something else under its id was left, and is not asked about again,
  so it stays left even if a writer then puts back exactly what the
  import had stored, for as long as Weaviate lacks the id.
- It stores a new object only where the collection holds nothing under
  the id and the ledger has no entry. What somebody deleted in vellev is
  not brought back.
- Everything else is left as it is, and the ledger marks it: an object
  changed or replaced in vellev since the import stored it, one deleted
  there, one written under Weaviate's id by something else. The ledger
  keeps the entry of an object it leaves for as long as the collection
  holds it, so the same is said of it on every run, and forgets it once
  neither Weaviate nor the collection holds the object. An object under an
  id Weaviate never had is never looked at, with one exception, below,
  for a collection taken up without a ledger. So a writer that has
  moved to vellev, or one that mirrors Weaviate into vellev under
  Weaviate's ids, is not undone by a later run. An object a mirror
  stores exactly as the import would is the import's too, from the run
  that reads the two and finds them the same: it then goes when
  Weaviate's does. One the ledger still marks as another writer's when
  Weaviate deletes it is left, whatever it holds.

In short: the import deletes or writes over nothing in vellev it cannot
show it put there, but for one narrow act an operator asks for in so
many words, once, of a collection that was there before its ledger.

The object and its ledger entry are written in one atomic step. The step
that replaces or deletes an object is conditional on the version the
object was at when the import read it, and a version is of everything an
object holds: every property, those the collection gained since the run
began included, and its vector. So the step fails if anything at all of
the object changed, or the object went, between that read and the step,
and nothing is asked of Weaviate in between. A step that fails so is
made again from a new reading, which finds the object another writer's
and leaves it; where several objects went in one request, the whole
request fails, nothing of it is made, and each of its objects is settled
again by itself from a new reading. No write that lands between the
import's read and its write is lost: not one to a property, not one to
the vector alone.

A writer that changes an object and changes it back around the import's
write is met as one that changed it: the step is refused, the object
reads as it did before, nothing explains the refusal, and the run stops
with the node's 409 rather than guess. Nothing was written; the next
run, with the writer quiet, settles the object.

This takes nodes that give objects versions, which those of 0.2 do. Read
from a node that gives none, the run stops before it replaces or deletes
anything.

### Deleting

Nothing is deleted while Weaviate is walked. What the ledger has and the
walk did not list is first only counted.

- **A run deletes at most `--max-deletes` objects of a class (1000) and
  at most `--max-delete-fraction` (0.05) of what was imported of it or
  of what the collection holds, whichever is fewer, and never the last
  object the collection holds.** A collection of up to twenty objects
  may so lose one in a run, and one of a single object none. A run that finds more gone deletes none of them, reports
  them as `pending` beside the `budget`, and fails: a Weaviate that was
  emptied, restored from a backup, or is not the one imported looks
  exactly like one that deleted a great deal. If they are truly gone,
  raise the two for one run; only `--max-delete-fraction 1` lets a run
  empty a class.
- `--no-delete` deletes nothing, and counts what is gone as `pending`.
  The run fails while anything is pending, as one over its bound does:
  what is gone from Weaviate and still in the collection is not settled,
  whoever chose to leave it.
- Within the bound, each object is asked for by itself twice,
  `--confirm-secs` apart (5), of every copy of the class
  (`consistency_level=ALL`). Before each asking, and again before the
  collection is read, Weaviate must answer that it is ready, every shard
  of the class must be loaded, and the class must be the one that was
  imported; and an answer that it holds no such object is believed only
  if it says it is ready straight after. A Weaviate that is starting
  answers that it holds no such object, or no such class, for those it
  holds. One it turns out to hold is settled like any other.
- A class is known by the names Weaviate gave its shards when it made
  it. One made again under the same name has others: the run stops
  before storing or deleting anything of it, and goes on only with
  `--accept-remade`, still within the bound. This does not tell a class
  restored from a backup, which keeps its shards' names, nor one emptied
  without being dropped: for those, as for a class with tenants, whose
  shards are named after its tenants, the bound is the guard.

On a Weaviate of several nodes, tried with two of 1.36.8: the shards
listed are those of every node, whichever node is asked; with a copy
down, an object asked for of every copy is answered with a failure,
never as not held, and Weaviate says it is not ready. A shard's status
does not say that one of its copies is down.

### Collections that had no ledger

A collection that was there before its ledger is taken up on the next
run: every object of Weaviate's is given its entry, by what the
collection holds under its id, a page of both at a time, the walk
resuming where it stopped. **That is every collection an earlier
release imported**, and any that something else made.

Without a ledger nothing tells an object Weaviate gained since from one
somebody deleted in vellev, nor one Weaviate changed from one somebody
changed in vellev, nor one Weaviate deleted from one somebody wrote to
vellev. Weaviate's times do not tell either: a batch that writes an
object again gives it a new time of creation. So, by default:

- What the collection holds exactly as Weaviate does becomes the
  import's.
- **What it lacks, or holds otherwise, is not copied.** It is marked in
  the ledger as `withheld`, with what the collection held, counted under
  that name on every run, and the run fails, saying so: a run never
  settles over objects it did not copy. For a collection an earlier
  release imported, that is every object Weaviate gained or changed
  since that import last caught up, and every object holding a number
  the earlier release read a digit off (see the release notes).
- **What it holds that Weaviate does not is not deleted.** On the first
  taking up of a collection nothing has ever kept a ledger of, each such
  object is noted in the ledger as `unknown`, with a hash of it as it
  was then, and counted under that name on every run; the run fails
  until somebody says whose they are. This noting is the one time the
  import looks at an object under an id Weaviate never had. It lasts as
  long as that taking up does, across runs if the taking up is stopped
  and begun again, so the answer `--sole-writer --delete-unknown` asks
  for covers all that time. No later run notes any, not even a taking
  up begun again because the ledger was lost: what the collection holds
  by then may have been written since.

Two imports of a tenant must not run at once, from one machine or two.
A state file keeps out a second run that shares it, and nothing keeps
out one with another. So every write over a ledger entry, and every
forgetting of one, is made only if the entry is still at the version it
was read at, and every first note of one only if there is still none, so
a step that meets a write made meanwhile makes nothing.

That write can be the import's own: one a stopped run, or a try given up
on, had still on its way. Each entry, and the note of where a collection
was imported from, names the run that wrote it, and the state file keeps
the ids of its last 64 runs. Where an object is being copied or removed
and the entry met is one of theirs, the run reads again and carries on.
It stops, saying that its own write arrived late and to run it again,
where the write is of the note, or of ledger entries written by
themselves. It stops too where an entry is gone, as nothing then says
who removed it: the message says it may have been an earlier delete of
the import's own, or another import. It stops as for another import
where what it met names no run the state file knows: another's, or its
own if the state file was lost or the write was sent by an earlier
release. An import running from a copy of the state file may know the
run that wrote what it meets. So where the entry is of a later change of
the object than the run read, as it also is where Weaviate has since
been set back, the run asks Weaviate for the object again and goes by
that; and a run that was removing the object stops where Weaviate holds
it again. And at its end a run stops if the note of a collection it copied
is gone, or names no run or another than itself, unless the import of
the collection was ended: an import that began meanwhile wrote it, even
one from a copy of the state file.

The import keeps one more collection in the tenant, `vellev_imports`,
which says of each class where it was imported from and how. If that
alone is lost and the ledger is still there, the next run takes the
collection up again beside the ledger: every entry stands as it is,
nothing is noted as unknown, and an object of Weaviate's without an
entry is withheld as above. The run records the Weaviate it is given as
the one imported, having nothing to hold it against, so give it the
right one. With the ledger and the note both lost, nothing
tells the collection from one never imported with a ledger: it is taken
up as one, what it holds that Weaviate does not is noted as unknown
again, objects written since the import among them, and none of that is
deleted unless a run is told both `--sole-writer` and
`--delete-unknown`.

**The ledger and the note are the import's memory, and are not to be
written by hand.** A ledger or a note lost whole is seen for what it
is, as above. One emptied or edited is not: the import believes what a
ledger that is there says, and a ledger with no entry for an id says
the id was never imported. So if entries are deleted from a ledger, an
object somebody deliberately deleted from vellev is stored again from
Weaviate by the next run, as one new to Weaviate, and an object another
writer changed keeps no mark of whose it is beyond what it holds.
Nothing remembers otherwise. To be rid of a ledger, end the import, or
drop the ledger whole.

The taking up over, an object Weaviate lists without an entry is new to
Weaviate, and is stored. Two things settle what was withheld or is
unknown, and the run fails until one of them is said:

- **`--sole-writer`** says nothing but an import has written to the
  collection, at any time since before it was taken up. Then what was
  withheld is stored or replaced, on that run or any later one. It
  deletes nothing by itself. Say it only if it is true: anything else
  written there is written over.
- **`--sole-writer --delete-unknown`** says that too, and asks for the
  unknown objects to be deleted: each is taken for one Weaviate deleted
  before there was a ledger, and is deleted as anything is, within the
  bound, after Weaviate has twice said it does not hold it, and only if
  it is still exactly as it was noted; one changed since is left,
  counted as `unknown`, and stays so until it is said to be another
  writer's. Objects stored in the collection after the taking up are
  never among them, whatever a run is told. An object another writer
  stored during the taking up is among them, which is why the flag is
  honest only if `--sole-writer` is. Once the last of them is deleted
  or settled, nothing is owed, and the two flags do nothing more.
- **`--other-writers`** says something else has written to the
  collection. It marks as another writer's exactly this: every object
  of Weaviate's the collection lacks or holds otherwise than Weaviate
  does, and every object it held at the taking up that Weaviate did
  not; whether a run found them before and withheld or noted them, or
  finds them now, as when the flag is given on the first run over the
  collection or to go on with a taking up that was stopped. What the
  collection holds exactly as Weaviate does is not marked, whatever is
  said: it is the import's, and goes on being replaced and deleted as
  Weaviate changes and deletes it. Like the other two it is said of
  every class of the run; name the classes it is true of with
  `--class`. What it marks is left alone for good, all of it in that
  one run, whatever Weaviate has deleted of it since and however much. The
  ledger then keeps no hash of any of it, so nothing a later run reads
  can make it the import's again: no run, whatever it is told, copies
  over it, deletes it, or stores it again if the other writer deletes
  it, not even when Weaviate comes to hold another object under the id.
  These entries stay for as long as the import does. It cannot be said
  with `--sole-writer` or `--delete-unknown`, and there is no taking it
  back but ending the import and importing into a collection made
  anew.

### Ending an import

```sh
vellev import finalise --to http://vellev:8080 --tenant acme
```

Once writes have moved to vellev and a last run has settled, end the
import (of each `--class`, or of every class). It drops the ledgers, and
with them what they take on the node, and notes in the tenant that the
collections are no longer imported, so that a later `import weaviate`
refuses them rather than change what is now vellev's own.

### What a run reports

Per class:

- `stored`, `changed`, `deleted`: the objects it added, replaced and
  removed.
- `kept`: the objects of Weaviate's the ledger marks as another
  writer's. The same on every run while they stay so.
- `withheld`: the objects of Weaviate's that were not copied into a
  collection taken up without a ledger. The same on every run until one
  with `--sole-writer` or `--other-writers`.
- `unknown`: the objects such a collection held, when it was taken up,
  that Weaviate did not. The same on every run until one with
  `--sole-writer --delete-unknown` or `--other-writers`.
- `left`: objects gone from Weaviate that stay in the collection because
  they were not as the import had stored them: another writer's, and no
  fault of the import's. Their entries are kept, so the same on every
  run, and Weaviate is not asked about them again. Once the other
  writer removes one from the collection, its entry is forgotten and it
  is counted no more.
- `barred`: ids said, with `--other-writers`, to be another writer's,
  which neither Weaviate nor the collection holds now. Their entries
  are kept so that nothing is stored under them again.
- `pending` and `budget`: see above.
- `refused`: objects vellev cannot hold, by id, with why. One stops the
  run unless `--skip-refused` is given. That passes over what the
  import finds unfit before sending it, and a new object a node
  refuses; it does not pass over a replacing or a deleting a node
  refuses as invalid, since those are conditional on a version and a
  node does not say whether the object or the condition is at fault:
  the run stops.
- `weaviate`, `imported`, `vellev`: how many objects Weaviate holds, the
  ledger has accounted for, those withheld aside, and the collection
  holds.
- `ended`, beside the classes: those passed over, in a run of every
  class, because their import was ended. Named with `--class`, such a
  class is refused.

The command exits with

- **0** when everything that is the import's is as Weaviate has it.
  Objects of another writer's do not count against it.
- **3** when Weaviate was written to behind the catch-up: run again.
- **1** when something is left that another run will not put right by
  itself: objects withheld or unknown, objects gone and not deleted,
  objects refused, a comparison that found differences or
  looked at nothing, or any failure.

`--strict` makes it 1 as well whenever a collection holds anything that
is not as the import left it.

The counts do not say that the collection holds what Weaviate does: a
run does not read again an object Weaviate has not changed. `--verify`
does. It changes nothing, and compares the two object by object, by the
same hash: over 20 pages of the ledger picked at random, or as many as
it is given, or over everything Weaviate holds with `--verify-all`. The
pages are the ledger's, so that ids that lie close together, as counted
or time-ordered ids do, are looked at as any others; picking them takes
listing the ledger once. It reports, under `verified`, how many it
`looked` at, how many are the `same`, how many of the import's are
`different` or `missing`, with some of their ids, and how many are
`kept` by another writer, `withheld`, `unaccounted` for, or `gone` from
Weaviate while the collection still holds them. It counts `withheld`,
`unknown`, `left`, `barred` and `kept` over the whole ledger as a run
that imports does, and fails on the same terms: on anything withheld,
unknown, different, missing or gone, and on looking at nothing of a
class that holds objects. Of every entry that says Weaviate no longer
holds its object, or that is of what the collection held when it was
taken up, it asks Weaviate whether it has come to hold the id; one
Weaviate holds is counted as the next run would settle it, by the run's
own rule: the import's if the collection holds exactly Weaviate's,
another writer's if it holds something else, withheld if it was there
at the taking up, and `different` only if it is still what the import
stored. Told the same and with nothing changed in between, a run, a
comparison straight after it and the next run say the same, which a
test holds for every state the ledger can be in; that is all that is
promised of them. With something changed, they may differ, and the
comparison is the more wary: where Weaviate has deleted an id since
the last run, it counts the object `gone`, and fails, though the next
run may delete it, if it is the import's own, or find it another
writer's and leave it, and settle. `--verify-all` also counts, as `extra`, the objects the
collection holds that the ledger has no entry for: another writer's,
under ids Weaviate never had, and no fault of the import's unless it is
told to be `--strict`. `--verify` of some pages cannot see them.

### What it costs

- The ledger holds one small object for each imported object, with no
  vector, nothing indexed and nothing searched. Measured over 60,000
  entries, that is 135 bytes each in the tenant's log and 106 once in a
  segment and its manifest, and about 447 bytes each in the node's
  memory while the tenant is held: for a class of 4.2 million objects,
  some 0.45 GB of files and 1.9 GB of memory. `import finalise` frees
  both.
- It is ordinary tenant data: backed up and restored with the tenant,
  dropped with it, and listed among its collections, as is
  `vellev_imports`, which holds one object per class saying where it
  came from.
- A catch-up lists the whole ledger, a page at a time. Until the node
  lists a collection without sorting all of it for each page, that
  listing grows with the square of the ledger; `--page` is therefore as
  large as the node allows unless given.
- A catch-up asks Weaviate for every id, without vectors, and fetches
  what changed: a page at a time where much of a page changed, one
  object at a time where little did. With the default `--skew-secs` of
  300 it also fetches again whatever changed in the five minutes before
  the last catch-up began, and stores none of it that is unchanged.
- A comparison asks Weaviate for each entry that says Weaviate no
  longer holds its object, and each of what the collection held when it
  was taken up that Weaviate did not: one request each, one after
  another, whether it compares everything or some pages, since it counts
  those entries over the whole ledger. For each such id Weaviate holds,
  it reads the collection's object too: one more request. The rest of
  the entries cost it nothing but the listing of the ledger.
- Each run asks the collection whether it still holds every object the
  ledger says was left or is unknown: one at a time where a page of the
  ledger has few, and by listing the ids between them where it has
  many. A collection with a great many of another writer's objects that
  Weaviate deleted pays for that on every run.
- A request to the node carries at most `--batch-bytes` (8 MiB) and at
  most 8,192 changes, what a node commits together with other writers'
  requests, an object and its entry always in the same one.
- A request Weaviate fails or turns away is asked again for
  `--patience-secs` (600) before the run stops.

A collection is caught up only from the Weaviate it was imported from,
known by its address. Where the address changes between runs, as through
a tunnel, name the Weaviate with `--from-name` on every run. A
collection that is dropped is imported again from the start, its ledger
with it; drop one only if nothing but the import has written to it,
since whatever else did is gone with it. Two runs cannot share a state
file.

## Run

```sh
export VELLEV_DATABASE_URL=postgres://vellev:vellev@127.0.0.1:54329/vellev
export VELLEV_STORE=file:///tmp/vellev        # or s3://bucket, with the usual AWS variables
export VELLEV_API_KEYS=dev-key
cargo run -p vellev -- serve --listen 127.0.0.1:8080
```

A supervisor can hand the database URL and the admin keys over on an
inherited pipe instead, so they are in neither the node's command line,
which any user can usually read, nor its environment, which other processes
of the same user can read. `serve --secrets-fd 3` reads, from descriptor 3,
a 4-byte big-endian length and then a JSON object holding
`VELLEV_DATABASE_URL` and `VELLEV_API_KEYS`. Both are required, and neither
may also be set on the command line or in the environment. The descriptor
must be the read end of an inherited pipe (not close-on-exec) that the
supervisor wrote the payload to once and closed its own end of before
starting the node, and no other copy of the write end may survive, in the
supervisor's other children included. The payload may be at most 16 KiB less
its 4-byte length, so it fits a default fresh pipe written before the node
starts. On Linux, a user over `pipe-user-pages-soft` gets pipes of as little
as one page, so keep the payload and its length within 4 KiB. Bytes after
the payload, a name given twice, any other name, and a blank value (for the
keys, only commas and whitespace) are refused, and the node gives up after
10 seconds (about 15 at most). Each start, a retry included, needs a pipe of
its own.

With the flag, the node takes nothing about Postgres from the environment: it
does not start while a `PG*` variable the driver reads (`PGHOST`,
`PGPASSWORD`, `PGSSLMODE` and the rest) is set, and a URL without a password
takes none from `~/.pgpass`.

Only these two secrets take the pipe; others, such as `--embedding-keys`
(`VELLEV_EMBEDDING_KEYS`) and the object store's AWS credentials, do not. On
Linux, another process of the same user can open the pipe through `/proc`,
from when the supervisor makes it until the node, started, has made itself
undumpable (which it stays only until the pipe is read), and so copy the
payload or replace it whole undetected: the pipe shortens the exposure rather
than closing it. Once read, the two secrets, like the node's other settings,
are held in its memory as plain text, so a process of the same user that can
debug the node or read a core dump of it can still get them: the node wipes
the buffers it read them from the pipe into, but not the copies it goes on
using, and does not stay non-dumpable.

`VELLEV_API_KEYS` are admin keys: they reach every tenant, and only they
create, drop and list tenants. Give each tenant's caller a key of its own,
which reaches that tenant alone; to it every other tenant is as one that
does not exist:

```sh
curl -sS -X POST -H 'authorization: Bearer dev-key' http://127.0.0.1:8080/v1/tenants/acme/keys
# {"id":"…","key":"vlv_…","created":"…"}: the key is shown this once
```

Keys are listed with `GET` and revoked with `DELETE …/keys/{id}`; a revoked
key stops working at once on the node that revoked it and within ten seconds
on the others. Dropping a tenant takes its keys with it, on the same terms: a
tenant made again under the same id within those ten seconds may still be
reached by an old key through another node. A key on an admin route is
answered 403.

A node lets go of a tenant nobody has used for `VELLEV_TENANT_IDLE_SECS` (15
minutes), flushing it first, so any node can take it. `VELLEV_MEMORY_MB`
bounds what the tenants a node holds may take in memory together; past it
the least recently used are let go. A tenant whose merge has planned is kept
until the merge ends, and at most 15 minutes, so the node can hold more than
that meanwhile. It counts each tenant at what opening it took, and what
tenants being opened hold, not what a flush or merge copies while it runs,
nor what a restore has loaded and not yet committed. For a tenant the node
writes for, a segment a flush or merge wrote since it was opened counts by
its rows alone, until the tenant is opened again; a copy it reads from
counts such a segment at what loading it took. Where opening took less than
the rows come to, the rows still decide what is let go. What opening alone
puts over the budget lets go no tenant used in the last 30 seconds (longer
for one slow to open), nor the one used last: `vellev_memory_over_budget`
says how far over the node is. A load ending while a sweep looked counts
twice in that sweep, which can let go tenants one count would have kept, and
read high: alert only on several sweeps in a row. With one tenant there is
nothing to let go.

`VELLEV_MERGE_BUILD_BYTES` is what all merge builds together may hold. A
merge is planned to come to no more than its build's share of it, halved, so
a segment too large for that is left as it is. `VELLEV_MERGE_BUILDS` is how
many are built at once: unset, one for each 1.68 GB of the allowance and at
least one, or two with no allowance. With `VELLEV_MERGE_BUILD_BYTES` unset,
merges have no such limit. A share that holds, halved, under 400,000 rows of
768 dimensions is warned of at start and in `vellev_merge_cap_short`, and
`vellev_segments_full_unclustered` counts the segments too large to merge
that are searched by a scan.

A restore that finds a segment's index file damaged goes on without it. The
segment is searched by a scan until the node builds the index again, one
segment at a time, between its merges and under the same limits.
`vellev_segments_index_missing` counts the segments without the file. One too
large to build under those limits is logged, searched by a scan and counted
for good.

Merges are also held to what the node is measured to hold. While its
anonymous memory is at or past `VELLEV_MEMORY_HARD_LINE_PERCENT` (85) of the
cgroup's `memory.max`, the node stops the merge planned last, a `compact`
request's included, and lets its tenant go if nothing is using it, without
flushing it: its latest writes are read back from the log at the next open.
It then waits ten seconds, thirty while a stopped merge is still ending,
before stopping another, unless memory has climbed by 2% of the limit
meanwhile (`vellev_hard_line_stops_total`). 0 turns the line off, and a
cgroup with no `memory.max` has none. Flushes and opens are not stopped.
No merge is begun whose build is reckoned not to fit under that line: a
smaller one is made if one fits, and one passed over is counted
(`vellev_merges_skipped_total{reason="no_room_in_memory"}`), with a warning
when the same tenant's keeps being.

The rows not yet flushed are bounded in bytes too, and writes are refused
with 429 and a `retry-after` past that bound or near the memory limit
(`vellev_writes_held_for_memory_total`; those refused as the whole node's
memory was at its line are counted in
`vellev_writes_held_at_memory_line_total` too). Two other refusals for rows
held are counted apart: as many writes already wait for their vectors to be
made as may (`vellev_writes_held_for_vectors_total`), and rows that cannot be
flushed, their tenant's flushes failing or its hold out, holding as much as
they may (`vellev_writes_held_for_unflushable_total`). Deletes and changes to collections,
which add no rows, are refused for neither of these, nor at the memory line;
the bound on waiting writes below can refuse them. **This does not bound the node's
memory: large writes can still get it killed, even one sender at a time.**
In tests on 2 GiB, 20
requests of about 30 MiB at once killed the node, and so did one sender of
33 MiB writes back to back (DW-1052). The two limits:

- `VELLEV_UNFLUSHED_MB` bounds the rows not yet flushed, across all
  tenants; unset, it is an eighth of the cgroup's `memory.max`, and 0 is no
  bound (the memory line below still applies). The write that reaches it is
  taken whole, so while flushes work the rows can pass the bound by less than
  one write; while they fail, one more write per tenant can pass it. Past half of it the tenants
  holding the most are flushed early, two at a time, however few their rows.
  A tenant whose flushes are failing is refused once it holds a quarter of
  the bound, or the failing hold half of it between them, so that they do not
  stop the others. Writes waiting for their vectors to be made wait within
  half the bound between them, a tenant's within a quarter; one whose way of
  embedding has nothing waiting on it is taken besides.
  One write that would by itself hold more than the bound is refused before
  any of its vectors are made, with 413 `too_large`, however empty the node:
  nothing of it is stored, and sending it again changes nothing. Send it in
  smaller batches; the refusal's `limit` is the bound, in `held_bytes`, which
  is what the node reckons the rows will take, not the request's length.
  One write holds a sixteenth of `memory.max` at the most (128 MiB of 2 GiB),
  however high the bound is set, and is refused the same way past it, with
  that as its `limit`: it is kept in one log, which a restart holds whole. A
  write taken by a node with more memory may not open on a smaller one. This
  refuses writes that earlier releases took. A retry of a write already
  taken gets its first answer, once there is room for it under the bound on
  waiting writes below: a 429 before that does not say whether the first try
  was made. The importer makes a refused page an object at a time, which is
  slow if every page is over the bound: lower `--page` or `--batch-bytes`
  then. The client's `store_all` does not split again, so lower its batch on
  a small container. One object over the bound by itself needs a node with
  more memory.
- `VELLEV_WAITING_WRITES_MB` bounds what writes waiting for their commit
  hold on the node, from before their bodies are read until no part of the
  commit's work holds them; unset, it is a sixteenth of the smaller of the
  cgroup's `memory.max` and the machine's memory (128 MiB on 2 GiB), or
  128 MiB where neither can be read, and 0 is no bound. The node logs the
  figure and where it came from as it starts. A write is counted as the
  largest of its body, what its rows would take and what it holds parsed,
  and vectors the node makes are added. One tenant holds a quarter of the
  bound at most, but a write over the quarter is taken while its tenant holds
  nothing else. A write over 256 KiB and within the quarter that names a
  `Content-Length` and finds no room on the node for its body waits up to
  ten seconds for it, in a line of 256 at the most (not again at a node it
  is sent on to). Every other write there is no room for is refused at once,
  with 429 and a `retry-after`, as is one that needs more room once its body
  is read and finds none. So a busy node can refuse a write of 256 KiB or
  less, or one of no stated length, each time it is sent. Over 256 KiB, send
  a `Content-Length`. An eighth of the bound more is kept for requests of
  256 KiB or less that add no rows, so that a full node still takes deletes.
  One write that holds more than the whole bound is refused with 413
  `too_large`: send it in smaller batches.
- The body of any request but a query must arrive at
  `VELLEV_LEAST_BODY_KIB_PER_SECOND` (256) or more while the node keeps that
  bound: one that has taken longer than ten seconds and what has arrived of
  it at this speed is refused with 408, and nothing of it is made. 0 for no
  least speed. `vellev_write_bodies_being_read_bytes` is what of the bound
  is held for bodies still arriving.
- While anonymous memory is at or past ten points under the hard line (75%
  of `memory.max` by default) writes are refused while what a flush could
  free is a sixteenth of the bound (16 MiB at 2 GiB) or more, and it is
  flushed; under that they are taken. At the hard line itself every
  write that adds rows is refused. Rows already flushed
  stay in memory while their tenants are in use, so a node written to faster
  than its tenants are let go reaches its capacity and stays there: give it
  more memory, or fewer tenants. 0 for the hard line turns this off too.
- That capacity, measured: under five minutes of bulk writes a 2 GiB node (3
  CPUs, 768-dimension vectors, about 710 bytes of text a row, three tenants)
  held about 250,000 rows, then refused every write that adds rows for as long
  as the load went on. Reads were answered and every acknowledged row was
  kept. When the load stopped it took writes again within seconds, with room
  for only some thousands of rows (worked out, not measured). A tenant's rows
  are let go after 15 minutes with no read or write. Alert on
  `vellev_writes_held_for_memory_total` rising, and on
  `vellev_writes_held_for_unflushable_total`, which says flushes are not going
  through.

One tenant's data is held to a share of the node besides:
`VELLEV_TENANT_MEMORY_PERCENT` (25) of `memory.max`, its loaded and unflushed
live rows together. This is judged by what the node reckons rows take, not by
the process's measured memory. A write that would take it past is refused with
507 `over_capacity` (`vellev_writes_over_capacity_total`), which sending again
does not change: delete rows first, or give the node more memory. Neither
this limit nor the one on one write refuses a write that only deletes (a
tenant's backlog and rate limits, and the bound on waiting writes, still
can). A write that both deletes and adds is judged by what it adds alone,
with nothing taken off for what it deletes, so at the share it is refused
whole, with 507 where nothing else would make room:
send the deletes first, as a write of their own. A write that could not be made
anyway, as one naming an object that is not there, is told so in place of 507 or
413; refused with 429, it learns that once there is room. And a write that only
changes rows there are, taking no more between them than those rows did, is
taken a twelfth past the share: it is the write's total that is judged, not
each row. Where it is too much only with writes of the tenant's still being made,
it is 429 and worth sending again (`vellev_writes_held_for_own_writes_total`).
So it is where only the vectors of rows not yet flushed keep it out and flushed
vectors are read from local disk (the file store, or `VELLEV_CACHE_DIR`), as a
flush then frees them: while flushes are failing it stays 429 until one goes
through. A flush may free less than reckoned, so a 429 can be followed by a 507.
With no local copy such a write is 507. 0 for the percentage turns this off, and there is
no such line where the cgroup has no `memory.max`. A node serving tenants with large
writes needs at least 4 GiB; one with less starts as ever and says so in its
log.

The share limits one tenant's size. It is no promise that a node can always be
restarted. It was measured with one tenant, of one layout of segments, on a
2 GiB node: two large tenants opening together are not measured, and that the
same percentage holds on a larger node is assumed. A tenant already over its
share is not helped by it: its node may need more memory to open it.

Nor does the share count a read copy of the tenant. A node opening a tenant to
write to it lets go of that copy first, so that the two are not in memory
together, unless the copy is small and up to date (`docs/releases.md` has the
limits). An open given up as stalled can still hold memory for a while, beside
a copy loaded after it.

A tenant more than a twelfth past its share, as one can be on upgrade, is
refused every write that adds anything, one that makes a row smaller among
them, as the old row stays until a merge leaves it out: delete rows first.
Deletes, and writes that change nothing, are not refused for the share.

Rows deleted or replaced stay in memory until a merge leaves them out. While
they take a tenant more than a sixth past its share, its writes are 429 and
they are merged away sooner (`vellev_writes_held_for_dead_rows_total`). A
merge needs room for its build; where there is none the refusals go on, and
deletes are still taken. A write is 507 for good here only where it is past
that sixth by itself, none of the tenant's rows is still unflushed, and no
merge this node may build could ever leave the dead out: give the node more
memory (`vellev_writes_never_fitting_total`, with a warning naming the
tenant).

The client crate asks again after a 429, up to its `attempts` (4); a bulk
load is to keep waiting and asking past that, which it does with
`Options::turned_away_for`. `vellev import weaviate` waits so for
`--stall-secs` (900).

The node runs on jemalloc rather than the system's malloc. A flush or merge
copies a run's vectors and frees the copies among what it keeps; glibc's
malloc did not give that memory back, so a node held its high-water mark
until it was killed (a 1M-row, 768-dimension load in 10 GiB). jemalloc gives
it back: on Linux a background thread purges freed pages after about 10
seconds (`background_thread:true`, jemalloc's default decay), so memory
falls while the node is idle too. `_RJEM_MALLOC_CONF` tunes it further if
ever needed, for example `dirty_decay_ms:1000` for a shorter decay: the
jemalloc the node links has its names prefixed, so `MALLOC_CONF` is not
read and setting it does nothing.

`VELLEV_TENANT_QUERIES_PER_SECOND` and
`VELLEV_TENANT_WRITES_PER_SECOND` (objects) bound what one tenant may ask of
each node, not of the cluster; a tenant asking more is answered 429 with
`Retry-After`, and the client waits as long and asks the same node again.

`VELLEV_TENANTS` lists the tenants a node serves, comma separated; `*`, the
default, serves every one. A node never holds, follows for reads or backs
up a tenant it does not serve, so a large tenant can be kept to nodes of
its own and off the others' memory. Every request for any other tenant,
read or write, its keys, backups and restores, making it and dropping it,
is refused with `not_served_here` (421) and sent on to no node: send each
tenant's requests to nodes that serve it. The scheduled backups of a
tenant are taken by the nodes that serve it. A client given a
`not_served_here` asks that address no more for the request, and gives up
once every address has said it: a misrouted read fails after one request
to each address, never retried. The one thing any node does for a tenant
it does not serve is purge it: once a tenant is dropped, whichever node
takes the purge's claim lists and deletes its files and backups and drops
its own cache of it. That is safe, because a purge only deletes: it opens
no state, takes no lease, follows nothing and loads nothing of the tenant
into memory, and it runs under the purge's claim either way. Lists hold only once every
node runs a release that has them (see `docs/compatibility.md`).

A collection with an `access_rule` is read with a tenant's key only on
behalf of a person: the caller sends an identity token in
`x-vellev-identity`, a JWT signed with Ed25519 under a key id, for the
audience `vellev`, naming the tenant, the person's `identity_id` and
`teams`, and `exp`; a token with an `nbf` is refused before then. Both times
are given a minute's leeway. Every read is then narrowed to the rows the person owns
or that name one of their teams, whatever filter the caller adds; with no
token nothing of the collection is read. Admin keys read everything. Writes
are not narrowed: a tenant's key is trusted with every write, as an indexer
must be, and a write's answer says something of the rows it touches. A node trusts the public keys in
`VELLEV_IDENTITY_KEYS` (`KID=X`, X the key's 32 bytes in unpadded base64url),
so a key is rotated by trusting the new one beside the old.

`vellev serve --help` lists every setting. On SIGTERM a node reports not
ready and keeps serving for `VELLEV_STOP_DELAY_SECS` (a few seconds on Docker
Swarm; none is needed on ECS). It then stops warming and refuses every new
API request, with `503` and `Retry-After`, while what is in flight
finishes, for `VELLEV_DRAIN_SECS` at the most; what is still open then is
cut, and answered `503` as one that may or may not have been done, and
waited for as long again. Only then does it let go of
its tenants, so that another node takes them up while this one still answers,
and close its port, for `VELLEV_DRAIN_SECS` again at the most. Keep the
delay and twice the drain, with the time letting go takes, under the
platform's grace period; and the delay and four times the drain, for the
aborts of uploads the stop cut off to be sent too. A second SIGTERM or
ctrl-c cuts what is open, waits at most `VELLEV_DRAIN_SECS` for it to end,
and skips every other wait; the node still lets go of its tenants. A node
answers `/health/live` as soon as it is up and `/health/ready` once it has reached Postgres; until then
the API answers 503.

When the stopping node refuses a write another node sent on to it, for a
tenant it still holds, the node that sent it on waits up to 10 seconds for
the tenant to be let go, then sends the write to whoever holds it or takes
the tenant up itself. The refusal is passed back once the time is up; or at
once if the node that waits is stopping too, if it has no room for the write to
wait (64 MiB in all, each write counted as at least 64 KiB), or if it is a
restore. A large write may be answered `uncertain` in place of waiting: a
stopping node refuses it without reading all of it, and may close the
connection before its refusal is read.

```sh
call() { curl -sS -H 'authorization: Bearer dev-key' -H 'content-type: application/json' "$@"; }
notes=http://127.0.0.1:8080/v1/tenants/acme/collections/notes
call -X PUT http://127.0.0.1:8080/v1/tenants/acme
call -X PUT "$notes" -d '{"name":"notes","properties":[{"name":"title","data_type":"text","searchable":true}],"embedding":{"provider":"none","model":"client","dimensions":2}}'
call -X PUT "$notes/objects/00000000-0000-0000-0000-000000000001" -d '{"properties":{"title":"a red fox"},"vector":[1,0]}'
call -X POST "$notes/hybrid" -d '{"text":"fox","vector":[1,0],"limit":5}'
```

A tenant's segments are merged in the background once enough small ones
of like size have piled up, or one is half deleted rows. Files nothing needs any more are
deleted once no restore within the tenant's window can need them, and
`VELLEV_GRACE_SECS` (an hour) later. A node does not start with a grace
below fifteen minutes, or below three times what one request to the store
may take with its tries where that is longer (it is 9 minutes 21 seconds as
a node is set up by default, so fifteen minutes is the least): the grace is
all that keeps a file a restore within the window names from being deleted,
and it must cover a file being written a few minutes before it is
committed (the tries to upload it, its copy to local disk and three tries to
commit: 4 minutes 6 seconds at most by default), a restore waiting up to a minute
for a clean-up to settle what it deletes, and what the clocks of the node,
the store and Postgres differ by. That least is a stop-gap for a node set
up near its defaults, and follows the store's bound only. It does not cover
a long lease with a long database timeout (a file waits for its commit
through three tries, each a quarter of `VELLEV_LEASE_SECS` or
`VELLEV_DATABASE_TIMEOUT_SECS` if that is shorter: an hour's lease and a
timeout of fifteen minutes make that forty-five minutes of tries, after the
upload), a head file of more than one part (16 MiB by default), a clock
wrong by more than the grace, or a flush or merge that takes longer than
the grace. Nor does it cover a reader still fetching a segment of several
parts under a short restore window of the tenant's own: each file is given
two requests a part, 6 minutes 14 seconds a part by default. Until cleaning
up goes by the commits Postgres still holds instead of by time (DW-681,
with DW-668), raise the grace with the lease and the database timeout, and
with both, as raising one alone may change nothing where the other is the
lesser: it should exceed what one request to the store may take plus three
times the lesser of a quarter of the lease and the database timeout, plus
some twenty seconds for the file's copy to local disk, with room to spare.

A tenant can be put back as it stood at any moment of its restore window:
14 days unless `VELLEV_RESTORE_WINDOW_SECS` or the tenant says otherwise.
Every commit is a restore point, kept in Postgres. A restore is a commit of
its own, so nothing is lost by it and it can be undone by restoring to just
before it; requests answered before it stay answered. A restore named by
`x-vellev-request`, as the client crate names every one, is made once: asked
for again within a day it is answered as it was, so a retry never goes back
past what was written since; asked for again later, it restores again, and
asking for another state under the same name is refused (422). A restore
that fails, or is cut short by its node letting the tenant go, once its
commit was begun is answered as made if it was, and otherwise as of unknown
outcome: ask for it again by the same name. Another restore of
the tenant is refused while one runs. A node of an older release
does not know the name, so upgrade every node before restoring (see
[docs/compatibility.md](docs/compatibility.md)). With an admin key:

```sh
call "http://127.0.0.1:8080/v1/tenants/acme/restore-points"            # the window, earliest and latest
call -X POST "http://127.0.0.1:8080/v1/tenants/acme/restore" -d '{"at":"2026-10-07T08:00:00Z"}'
call -X POST "http://127.0.0.1:8080/v1/tenants/acme/restore" -d '{"position":42}'
call -X PUT "http://127.0.0.1:8080/v1/tenants/acme/restore-window" -d '{"secs":2592000}'   # null for the default
```

With `VELLEV_BACKUP_STORE` set, each tenant is also backed up once a day
(`VELLEV_BACKUP_EVERY_SECS`), whether or not any node holds it, unless the
node is told not to look for backups to take of its own accord
(`VELLEV_BACKUPS_SCHEDULED=false`, for a cluster whose backups some nodes
take and others do not; such a node still backs up when asked and purges
removed tenants), and backups
are kept 35 days (`VELLEV_BACKUPS_KEPT_SECS`), the newest always. Set
`VELLEV_BACKUP_TIERS` to thin them instead as they age, as `until:every` in
seconds, comma-separated: `86400:0,604800:3600,3024000:86400` keeps every
backup for a day, then the oldest of each hour to a week, then the oldest of
each day to 35 days, and none after. Off unless set, so an upgrade deletes
nothing today's 35 days keeps; a tenant's newest backup, and its newest
holding data, are kept whatever the tiers say. `VELLEV_BACKUP_SHIPPING=true` (off unless set) also ships every commit of
the tenants a node serves to the backup store as it is made, while every
node registered runs protocol 4 or later; it never delays or fails a write,
and `vellev_shipping_lag_seconds` says how far behind it is (see the
runbook). The claim hold
(`VELLEV_BACKUP_CLAIM_SECS`) must be shorter than `VELLEV_BACKUP_EVERY_SECS`:
a node refuses to start otherwise, so a backup every 900 seconds needs the
hold at 660 in the same deploy. One node
at a time backs a tenant up or restores it, by a claim it renews while it
works; `VELLEV_BACKUP_CLAIM_SECS` (fifteen minutes, at least three times
what one request to the store may take with its tries and half a minute
more for the store to apply one given up: 10 minutes 51 seconds as a node
is set up by default) is how long a node that died
holding one keeps others from the tenant's backups. A backup
copies only the files no earlier one has, so keeping many costs little more
than keeping one. A collection made with `"backup": false`, for data that
can be rebuilt, is left out: a restore from a backup does not have it (see
[the runbook](docs/runbook.md#collections-left-out-of-backups)). Everything of a tenant lies under its own prefix of the
one bucket, `{tenant}/`.

A tenant's backups are its own. Each tenant is given a lineage when it is
first made, an id it keeps for as long as it lives, and each cluster has an
id of its own. A backup says both, and lies under them in the backup store:
its record under `_backups/{tenant}/records/{lineage}/{cluster}/`, its files
under `_backups/{tenant}/data/{lineage}/{cluster}/`. A tenant made later
under the same id is another tenant, of another lineage: it neither lists
nor restores from the backups of the one before, and is given none of its
keys. A tenant is put back from one of its own backups, keeping the keys it
has now, so that a key revoked since stays revoked:

```sh
call -X POST "http://127.0.0.1:8080/v1/tenants/acme/backups"              # back up now
call "http://127.0.0.1:8080/v1/tenants/acme/backups"                      # list them, with what each left out
call -X POST "http://127.0.0.1:8080/v1/tenants/acme/restore" -d '{"backup":"<id>"}'
```

A backup asked for under an `x-vellev-request` name, as the client crate names
every one, is made once: asked for again within a day, with the same settings,
it is answered with the backup it made; asked for while the first is being
made it is answered `503` with `Retry-After`, to be asked again under the same
name; asked for with other settings under the name it is refused (422).
Without a name a backup is made each time.

A cluster that has lost a tenant takes it up again from a backup only when
told to adopt it. Listing the backups of a tenant the cluster does not
have, or has and has never written to, lists every backup kept under that
id, each with the lineage it is of and the cluster that took it. Adopting
one makes the tenant, if there is none, and restores it; with the commit
that restores it, and not before, the tenant becomes the tenant the backup
is of, with its lineage and its restore window. A restore that fails leaves
the tenant as it was, with nothing of the backup: ask again, or adopt
another. The tenant is given no key unless `with_keys` asks for those the
backup kept, which are the keys it had when the backup was taken: a key
revoked since then reaches the tenant again.

```sh
call -X POST "http://127.0.0.1:8080/v1/tenants/acme/restore" -d '{"adopt":{"backup":"<id>"}}'
call -X POST "http://127.0.0.1:8080/v1/tenants/acme/restore" -d '{"adopt":{"backup":"<id>","with_keys":true}}'
```

Only a tenant that has never been written to and has no key can adopt a
backup. One that has been written to is some other tenant of that id; a key
issued to an empty tenant was issued for whatever was to be put in it,
which may not be this, and is to be revoked first. Both are refused as a
conflict. Once it has adopted a backup the tenant is restored from its own
backups as any other.

A backup is listed for as long as its record is there, and nothing looks
whether its files still are until it is restored from. A backup that has
lost a file from the backup store stays listed as one to restore from, and
fails only then: the restore is refused as a `conflict` (409) whose message
names the backup and the file it lacks, and the command line prints it. So
is a restore by a cluster that still has the file in the tenant's own store:
a restore from a backup copies every file it needs from the backup, under
names of its own, and takes none from the tenant's store. The next backup
the same cluster takes copies back any file it lists that went, so a backup
that lists the lost file is mended by it. An
older backup whose lost file the tenant no longer lists is not mended by
anything: it fails at restore for as long as it is kept.

The same from the command line, with an admin key in `VELLEV_API_KEY`:

```sh
vellev backup --tenant acme take                                # waits out a backup under way, up to an hour
vellev backup --tenant acme list
vellev backup --tenant acme points
vellev backup --tenant acme restore --at 2026-10-07T08:00:00Z   # or --position N, or --backup ID
vellev backup --tenant acme restore --adopt ID                  # with --with-keys, the keys the backup kept
vellev backup --tenant acme window 2592000                      # no number for the default
```

The backup store is trusted: a backup lists key hashes and files, and
whoever can write to the store can shape what a restore brings back.

A cluster writes, prunes and purges only the backups it took itself, under
its own id. So one backup store may serve several clusters, and a cluster
may be given another's to adopt tenants from, as a new cluster is after the
old one is lost, or one set up to rehearse that: whatever it then does with
a tenant it adopted, removing it included, deletes nothing the other
cluster took. From there on it backs the tenant up under the tenant's
lineage and its own id, copying every file once, and the tenant is restored
from what either cluster took of it. To bring tenants back in a new
cluster, start it with `VELLEV_BACKUP_STORE` set to the old one's backup
store, or to a copy of it, and for each tenant list its backups and adopt
the one wanted.

Removing a tenant removes everything the cluster keeps of it. Its keys and
restore points go at once; `VELLEV_PURGE_AFTER_SECS` (ten minutes, at least
two leases) later, once any node that held it has stopped committing, one
node deletes its files and the backups this cluster took of it, forgets its
history in Postgres a batch at a time, and every node drops its cached
copies. With a backup store the purge waits at least
`VELLEV_BACKUP_CLAIM_SECS` (fifteen minutes), so that no backup of the
tenant still holds its claim. The purge is done, and a tenant may be made
again under the same id, only once a pass over its files and backups finds
nothing left; until then making one is refused with the code `purging` and
a `Retry-After` of the least that may be, a lower bound and not when the
purge will be done. One node at a time purges a
tenant, by a claim it renews before every listing and every batch of
deletes, and which is renewed only while the purge is still that node's to
do and no tenant of the id has been made: a node that stalls in the middle
of a purge deletes nothing of a tenant made since. A purge that fails once
it has sent a delete is taken up again only when its claim has run out,
`VELLEV_BACKUP_CLAIM_SECS` later at most, and not at once: a delete it gave
up on may yet land, and must not on a tenant made since, least of all one
taken up again from a backup, whose files have the names they had.

A node that stalled may still land a file after that: a writer's upload,
or a backup's copy. So for a day after a purge the tenant is looked over
again every fifteen minutes, by one node at a time. Whatever is found among
the backups this cluster took of its lineage is deleted, whether or not a
tenant of the id has been made since. Whatever is found among its files in
the store is deleted only while there is no tenant of the id, by purging it
as before, and no tenant of the id can be made meanwhile. What is never
deleted is a file that lands more than a day after the purge, or one that
lands among the tenant's files in the store once a tenant of the id has
been made again, which lies there until that tenant's cleaning up takes it;
neither can be reached, a backup left so being of a lineage no tenant has.
A backup finishing after the removal forgets itself.

Removal is final. Nothing is kept in the cluster from which a removed
tenant could be restored: the backups it took go with it, and a tenant made
under its id afterwards is not given them even if a copy turns up. A tenant
removed here can be brought back only from backups this cluster did not
take, or from a copy made elsewhere beforehand, by adopting one. For a day
after the purge the cluster deletes whatever appears under the removed
tenant's lineage and its own id in the backup store, so a copy of its own
backups is adopted in another cluster, or put back only once that day has
passed.
A node gives up on whatever stops answering, so that a tenant held up by a
dead connection passes to another node rather than waiting with it:

- Each request to Postgres, and each wait for a connection to it, is given
  up after `VELLEV_DATABASE_TIMEOUT_SECS` (10). A request given up leaves its
  connection to be checked before it is used again, which on a connection
  that went silent lasts until TCP gives up on it. Bound that on the server
  and in the kernel too: set `statement_timeout`, `tcp_keepalives_idle`,
  `tcp_keepalives_interval` and `tcp_keepalives_count` for the role
  (`ALTER ROLE vellev SET statement_timeout = '10s'`, and so on) or in
  `postgresql.conf`, and keep the OS's TCP keepalive and retransmission
  limits short on the nodes. sqlx sets no keepalive of its own.
- A file larger than `VELLEV_UPLOAD_PART_MIB` (16, from 5 to 5120) goes up
  in parts of that size, each a request of its own, and comes down a range
  of that size at a time. So a large segment is never one request and
  never past S3's 5 GiB limit on one. A file that needs more than 10,000
  parts (156 GiB at 16 MiB) is refused before any of it goes up.
- Each try of a request to the store is given up after
  `VELLEV_STORE_TIMEOUT_SECS` (30) and as long again as a part takes at
  `VELLEV_STORE_MIN_BYTES_PER_SEC` (a mebibyte a second, about 8 Mbit/s):
  46 seconds by default. A link that carries a part slower than that is
  not supported: lower the one or raise the other for it, or its uploads
  and reads are given up. A request that fails in a way worth trying again
  is tried up to three times more, under a second apart, and after a
  timeout only if it is safe to repeat; the request is given up once all
  four tries and the waits could have run out (three minutes and seven
  seconds by default). A range of a file coming down that is given up is
  asked for once more, from the bytes that had come.
- An upload that fails, or whose caller stops waiting, is aborted, and a
  node told to stop waits for those aborts before it exits (see above). One
  cut off too abruptly for that, as by a crash, leaves parts in the bucket:
  give it a lifecycle rule that aborts incomplete multipart uploads after a
  day (`AbortIncompleteMultipartUpload`). So does a scheduled backup still
  uploading when the node stops: the stop does not end it, so it is cut off
  only as the process exits, after the wait for aborts, and its own abort is
  never sent.
- Each step on the cache directory is waited for ten seconds and as long
  again as its bytes take at 20 MiB/s, after which the node carries on
  without the copy; the steps run on at most 64 threads of their own. With
  all of them busy a step waits as long again for one, so a disk that is
  busy and answering serves everything asked of it; with all of them kept
  by steps a disk never answered, the cache is passed over at once.
  Processes and containers on one host may share a cache directory. Files
  left part written there an hour ago or more are deleted as a node
  starts.
- **The cache directory has a size limit**, `VELLEV_CACHE_MAX` (or
  `--cache-max`), which is a number of bytes (`1073741824`), a size with a
  unit (`64GiB`, `500MB`) or a share of the size of the disk the directory
  is on, and is `50%` unless set. There is no unlimited setting: a cache
  that grows without bound fills the disk, and a node whose disk is full
  stops writing. Once the limit is reached, the files this process read
  least recently are deleted to make room (reads by other processes on the
  directory are seen only for the files they hold open, the rest by when
  they were written), except those a search is using, which are never
  taken from under it, by this process or by another on the directory; a
  file that there is no room for, because it is larger than the limit or
  everything is in use, is not copied, and is read from the store each time
  it is asked for (and the write that put it there is on the store all the
  same). Nothing is lost by it: the cache is a copy, and what is deleted is
  fetched again when it is next wanted. The limit holds for the files in
  the directory once the writes and fetches under way have ended. What
  cannot be taken away (a merge's spills, files part written, a file lent
  because there was no room for it, and the files a search still holds
  after their names are gone) is counted inside the limit, so while a
  large merge runs the cache has that much less room; and when that and
  what is held leave none, files are read from the store, not copied.
  Each mapped vectors file holds one open file descriptor while it is
  mapped: the node raises its soft limit to the hard one, and a container
  with a low hard limit wants it raised. Files another process maps are
  not known to this one, only refused by their lock, so a pass that is
  refused takes only what the write needs. A fetched file is not held
  until it is mapped: with a limit below what the searches hold, it may be
  taken away again, and after three fetches is read into memory.
  Set it below what the disk can spare: if the cache disk is shared with
  anything else, give a size and not a share, at most half of what is free
  for the cache. A share is read again from the disk at the first pass of the cache
  after an hour. The limit needs file locks to tell which files are in
  use, so the node does not start on a file system whose locks do not hold
  (some FUSE mounts), and says so: put `VELLEV_CACHE_DIR` on a local disk
  (ext4, xfs, tmpfs and a container's overlayfs pass). Give the store and
  the models directories of their own, beside it and not in it, as the
  image does (`/var/lib/vellev/cache`, `/var/lib/vellev/models`).
  NFS is not supported. One host only: a directory shared between hosts is
  not covered. **The directory is the cache and nothing else**: the limit
  deletes files in it, so the node does not start if `VELLEV_MODEL_DIR` or a
  `file://` store lies inside it. Each file a search maps takes a file
  descriptor for as long as it does, so a node with many tenants wants a
  generous `ulimit -n`.
- Vectors are the exception to carrying on without the copy, since they
  may be more than memory holds: a vectors file not yet in the cache is
  fetched into it a part at a time and read there, never held whole in
  memory. Reading one through to check it is done `VELLEV_CACHE_LOADS`
  files at a time on a disk (two), the rest waiting their turn for as long
  as those that have one get on, however long that is: a tenant of many
  large files, or many tenants opened at once, all open. A file is given
  up when the disk has said nothing of it for ten seconds, or is slower
  all told than its share of 5 MiB a second, which with two read at once
  is 2.5 MiB a second each, for as long as they are read together and
  no longer; and those waiting are given up when nothing has moved for
  longer than one part of a file may take to come from the store and be
  written, which follows `VELLEV_STORE_TIMEOUT_SECS` and is about ten
  minutes as a node is set up by default. The tenant then fails to
  open, as
  unavailable, and opens when asked again once the disk answers. A file
  checked once is not checked again by that node while it lies as it did,
  so opening again goes on from where it failed, and opening a tenant a
  second time reads nothing through.
  A node whose cache directory cannot be written does not open tenants
  that have vectors.
- A merge gathers its vectors in the cache directory, not in memory, in a
  file of its own named `<id>.spill`, each 4 MiB write a step as above. As
  that file goes up, a part of it is in memory at a time, rounded up to
  whole 4 MiB pieces, and 4 MiB more, or all of it if that is less:
  `VELLEV_UPLOAD_PART_MIB` sets how large a part is. It takes the disk the
  merged segment's copy would take anyway, sooner: once the store has the
  file it becomes that copy, by a rename, and is not written again. So a
  node with its cache on a disk it can fill needs room for the vectors of
  each merge building at once, on top of the segments they replace, from the
  start of the merge. A merge with too little room for its vectors and as
  much again, or a gibibyte if that is more, is skipped with nothing
  written, counted in `vellev_merge_spills_skipped_total` and as `no_room`
  in `vellev_merges_ended_total`, and tried again in a later round; the
  round goes on to clean up, which is what frees that disk, as it does when
  a merge fails. A disk that fills all the same, or stops answering, fails
  the merge where it gathers, counted in
  `vellev_merge_spill_failures_total`, and commits nothing.
  `vellev_merge_spill_bytes` says how much such files hold for as long as
  they lie on disk: one whose removal failed, or could not run as every
  thread of a disk that stopped answering was held, stays and is counted
  until the node next starts on the directory. A merge stopped, dropped or
  failed takes its file with it, on a thread nothing waits for; one left by
  a node that was killed goes as a node next starts on the directory,
  however new, and a file another process is still writing is left alone.
  Nothing sweeps the directory while a node runs. As a file goes up it is
  read a piece at a time off the threads that serve requests, so that a disk
  that stops answering fails the upload and holds up nothing else. A node
  with no cache directory gathers in memory.
- A flush's, a merge's and a restore's segments are built and go up before
  writes wait on them; a failure there commits nothing, leaves the writer
  as it was and deletes what went up. Writes wait only while a commit is
  made: its head file goes up, the commit is recorded, each try given up
  after a quarter of the lease, and it is adopted in memory.
- Writes that arrive together share a commit: up to 64 requests
  of them, and no more than 8,192 mutations or 12 MiB, so that the log
  file a commit writes goes up in one request and is applied in memory in
  a fraction of a second, which is as long as reads wait on it. A request
  larger than that on its own is committed alone.
- Cleaning up deletes at most a thousand files at a time, sixteen at once,
  and for no longer than a minute, after a minute at most of finding them,
  between which flushes and merges go on.
- One request deletes at most 8,192 objects by filter. A delete with no
  `limit` deletes every object that passes, and is refused as invalid,
  deleting nothing, if more than 8,192 do. A delete with a `limit` of up
  to 8,192 deletes that many of them and says how many it did; fewer than
  the limit means none were left. The deletes by filter of one request
  count together, one with no limit for 8,192: a request whose deletes may
  come to more is refused. To delete however many pass, send the delete
  with a limit until it deletes fewer than the limit.
  **Each time must be a new request, with a new `x-vellev-request`**: one
  sent again under the name it had is answered as it was and deletes
  nothing more. Every one is a commit of its own, so stopping part way
  loses nothing and going on is only sending it again; what is deleted in
  the end is whatever passes until none does, objects written meanwhile
  included, not what passed when the first was sent. A delete counts
  against the size of the commit it shares with other writes as its limit
  does, so a small one shares a commit and one of the full 8,192 has a
  commit to itself; each object deleted counts as a write against the
  tenant's rate.
- A node answers `VELLEV_READS_AT_ONCE` reads at once (256), so that
  reads stuck on a disk cannot take every thread a commit needs. One
  tenant may have every turn while no other asks. While a read waits
  whose tenant has less than half of them, no tenant that has half or
  more is given another, so turns that come free go to tenants with
  fewer; with every waiting tenant at half or more, a free turn goes to
  whichever asks first. A read that finds no turn waits
  `VELLEV_READS_WAIT_MS` for one (500) and is then turned away as
  unavailable (503) with `Retry-After: 1`, which the Rust client waits
  out before it asks again. The turn is for the reading alone, and is
  taken last: a search whose text is being embedded, or whose tenant is
  being opened, has none yet and keeps none from any other read. The
  reads that take a turn are the searches (`nearest`, `keyword`,
  `hybrid`), listing objects and counting them, which are answered off
  the request's own thread; getting one object, a collection or the
  collections takes none.
- Every read counts against its tenant's rate, those that take no turn
  as well, with one exception: a read turned away for want of a turn is
  not counted if it had nothing costly done on the way. It stays counted
  if it had the coordinator asked (a `strong` read, or one after a
  position the node had not reached), a copy of its tenant opened, or
  its text sent to a model. What it only waited for another read to have
  done is that read's: of several that come for a tenant not yet open,
  or with the same text, the one whose opening or embedding it is is
  counted, and the rest are not. A text of up to 1,024 bytes embedded
  lately is not sent again, its vector being kept, and a model with a
  fault that stands is not asked at all. So a search by a new text that
  is turned away is counted, since it was embedded; turned away again
  with the same text, it is not counted again, so long as the text is of
  no more than 1,024 bytes, was embedded, and its vector is still kept; and answered at last, it
  is counted for the answer, twice in all. A search waits no longer than
  ten seconds (`VELLEV_EMBED_QUERY_SECS`) for its text's vector, whatever
  makes it.
- A commit does up to three steps on a thread of its own. One that finds
  no thread free for a step is given a quarter of its lease to get one,
  each step, before the wait counts against its writer; a writer held for
  longer than everything it waits on may take counts as stuck, and gives
  the tenant up. Once its commit is recorded, the work left is in memory,
  and it has only the time that may take: 5 seconds, and more the more
  rows the tenant holds and the larger the group of writes. A wait for
  searches or other reads to finish, or for a thread, is still allowed
  what it was before the commit was recorded.
- A commit names the position and head it follows, and Postgres records
  it only on those, so of two writers of one tenant only the one that has
  seen everything committed can commit, whatever their leases say.
- A write that commits nothing and names no request makes no commit to be
  refused: a delete of an object that is not stored, an upsert of one as it
  is stored, or a write refused for what the tenant holds as it is
  committed (404, 409 or 400). Before
  answering it the node asks Postgres whether its writer is still the
  tenant's. Where it is not, or Postgres does not answer, the write is
  answered `unavailable` (503) with nothing done: send it again. So while
  Postgres cannot be reached such writes fail too, those that would be
  refused among them. A tenant that has been removed is answered 404.
  Such a write can also be taken into one commit with writes that change
  something or name a request: if that commit fails, it is answered
  `uncertain` as they are.
  So may a write the node has taken in as it gives the tenant up, and has
  not yet come to ask about.
- A writer whose commit failed, or was given up, stops renewing its lease,
  as does one that holds writes up for longer than every bound on what it
  waits for; whatever was working on the tenant is stopped, and a write
  caught under way is answered as of unknown outcome.

Reads are answered by whichever node they reach, from a copy of the tenant
it follows. A write answers with `incarnation` and `position`; send them
back on a read as `x-vellev-after: incarnation.position` and the node
catches up that far before it answers (the Rust client does this for you).
`x-vellev-consistency: strong` waits for everything committed, and
`eventual` answers with whatever the node has, at most about a second old.

Every object read carries a `version`, and a `PUT`, `PATCH` or `DELETE` of
an object can be made `only_if_version` it is still at: in the body of a
`PUT` or `PATCH`, on an `upsert`, `patch` or `delete` in a batch, and as
`?only_if_version=` on a `DELETE`. A node of 0.1 ignores that query and
deletes, so send a conditional delete in a batch until every node is 0.2.
Two writers that read the same object cannot each overwrite the other's
change unknowing, as the one that comes second is refused with `conflict`
and the version the object has now, and reads again. The
version is of the object's content, properties and vector, so an object
changed and changed back is at its old version again, and a write
conditional on it then finds exactly the content it read. It is opaque:
compare versions for equality and hand them back as given; never order,
parse or make them. A conditional write of an object that is not there is
`not_found`. Pages of a collection (`/list`) come in id order at a cost of
their own size, so a walk of a whole collection costs its size once.

The API is described at `/openapi.json`, and by `vellev openapi` without a
running node. Every route under `/v1` needs one of the configured keys. A
collection may only name an embedding endpoint listed in
`VELLEV_EMBEDDING_URLS` or given a key in `VELLEV_EMBEDDING_KEYS`.

`GET /v1/limits` tells any key the most a request may ask for: results of a
search or a page (`VELLEV_MAX_LIMIT`), candidates each side of a hybrid
search offers, `oversample`, bytes of a body (`VELLEV_MAX_BODY_BYTES`),
seconds of a restore window, objects one request deletes by filter, and
reads the node answers at once (`VELLEV_READS_AT_ONCE`). A request that
asks for more of one of them than it may is refused with
`limit: {name, max}`, the name being the field here; the reads are not
any one request's to ask too many of, and a node answering as many says
`unavailable`. A node of a release before this answers that
it has no such route (404, or 403 to a tenant's key), for which the Rust
client's `limits()` gives `None`.

```sh
call http://127.0.0.1:8080/v1/limits
# {"results":1000,"candidates":1000,"oversample":1024,"body_bytes":33554432,"restore_window_secs":316224000,"deleted":8192,"reads_at_once":256}
```

Every failure is `{"error":{"code":…,"message":…}}`, and the code, not the
message, says what to do. A request for more than the node allows says
which limit and its most, as those names; one that asks for none at all,
`limit: 0`, is refused without it. A failure to find something says what
is missing: `tenant`, `collection`, `object`, `key`, `backup`,
`restore_point` or `route`. A tenant's key is told `tenant` of every other
tenant. A write refused and then named again is refused as it was, with
what was missing then, unless a node of a release before this kept the
refusal meanwhile, which keeps only that something was.

```json
{"error":{"code":"invalid","message":"limit must be from 1 to 1000, not 5000","limit":{"name":"results","max":1000}}}
{"error":{"code":"not_found","message":"collection notes does not exist","missing":"collection"}}
```

When a collection's text cannot be embedded, the answer is one of two, and
in both nothing was done.

`unavailable` (503) means it may work later, on this node or another: send
the request again. Everything that might pass is answered so, including
much that will not pass by itself, because a node cannot tell it from what
will: an endpoint or Bedrock refusing the node's key or credentials with
no more than a status (a firewall or a proxy answers 401, 403 and 404 too,
and a permission just granted takes a while to hold), a refusal worded
only in prose or in codes other than OpenAI's, which are not read, an
account with nothing left to spend (`insufficient_quota`, which paying
puts right), a model's input refused, which may be that text's alone, a
node with no AWS credentials, and a node with no network to fetch a local
model over. The cause is in the node's log each time; if it goes on, look
there.

`model_unavailable` (501) means the node that answered cannot use the
model as it is set up, and will not until someone puts that right. It is
said only of what the node's own build and setup settle, or what serves
the model says outright in its own code for it, and `reason` says which:

- `build`: the node's release does not run the model: the collection was
  made by a release that knew a model this one does not;
- `setup`: the node may not write the directory local models are kept in,
  which is `HF_HOME` if that is set and `VELLEV_MODEL_DIR` otherwise; or
  an OpenAI endpoint answers `invalid_api_key`;
- `provider`: an OpenAI endpoint answers `model_not_found`, Bedrock that
  the region has no such model, or the model's vectors are not the
  collection's size.

```json
{"error":{"code":"model_unavailable","message":"this node cannot use the collection's embedding model as it is set up","reason":"setup"}}
```

It never means the request is at fault or may be dropped. Keep it, and
send it again once the node is put right; one that brings its own vector
needs no model. Three things are promised of a node that meets such a
fault, and no more:

- It logs the fault at most once in 20 seconds for each model, as it is
  reached and with the key it is sent, whatever collections embed with it,
  and each `reason`, however many requests meet it, at once or one after
  another, hybrid searches that fall back among them, and whatever the
  model does meanwhile.
- A model that refuses every request is not asked again within 20 seconds
  of the first refusal; so a setup put right takes effect within that.
- A model that answers some requests and refuses others goes on being
  asked: an answer lifts the fault at once.

No request waits on another to find out whether a model can be used, so
the requests already on their way to the model when a fault first shows,
or that set out before the first of them hears of it, each reach the
model once and are each refused.

What a model's server says is logged, and passed on, without what is
shaped like a key in it. In what an HTTP endpoint answers, keys are
looked for in the first four kilobytes, before it is cut to the 300
characters that are kept.

The node knows its own key for an endpoint exactly, and takes it out
wherever it is: any run of eight characters of it or more, in any case
of ASCII letters, among the characters the endpoint's escapes stand for,
JSON's `\uXXXX` (surrogate pairs too), `\/` and `\\`, and `%XX`, in
either case of hex, and among the characters as they were said. What
stands for the run is taken out. Up to seven characters of it in a row
stay, as any word may share them; and anything escaped twice over, which
is not undone. Looking costs the length of what is looked through times
the key's, whatever both are made of: a key of 2,000 characters against
four kilobytes is some milliseconds of the node's time for each refusal.
A key for an endpoint is sixteen characters or more, with no space in
it, or the node does not start; nor is an endpoint reached with one in
code that makes it with `Http::new`.

What an endpoint said is known to be whole only when it said how much
it would send and sent it: by `content-length` with no coding, or in
chunks with `chunked` the last of its codings; over HTTP/2, only when
the stream ended. What is not known whole, as when the endpoint sends
until it hangs up, or hangs up short of what it said, or names another
coding, may be cut anywhere: whatever run of a key's characters it ends
with is left out, with any part of a character or of an escape it was
cut off in; and the start of the node's own key, four characters or
more, is left out of the end of what was said however it was framed.

A key known by how it begins is taken out anywhere but straight after a
letter, unless that letter ends one of the escapes `\n`, `\r`, `\t`,
`\uXXXX` and `%XX`:

- a JSON web token: `eyJ`, a full stop and `eyJ` again, with more after
  each, signed or not;
- a key beginning `sk-`, with 40 characters or more after that; or 20 or
  more with a letter and a digit among them; or 20 or more after
  `sk-proj-` or `sk-ant-`; or with some of it masked by `…`, `...` or
  asterisks and two characters or more left;
- a Hugging Face token, `hf_` and 30 letters and digits or more, or 20 or
  more with some of each, or masked likewise (three full stops at its end
  do not count);
- a Google API key, `AIza` and 35 characters, unless a letter or a digit
  comes straight after;
- an AWS access key id, `AKIA` or `ASIA` and 16 capitals and digits,
  unless a capital or a digit comes straight after.

Two more are known by what comes before them:

- what follows `Bearer` or `Basic`, if it is 16 characters or more and
  not only lower-case words joined by hyphens, underscores or full stops;
- the whole value of `key`, `token`, `access_token`, `api_key`, `api-key`
  or `apikey` in a query string, a key or not, up to the next `&`, space
  or quote.

Deliberately left: a key glued to the end of a word, since `task-…` and
`shf_…` are words and no provider writes a key so; a credential after
`Bearer` or `Basic` that is all lower-case letters; a key with no shape
of its own, such as an AWS secret or an Azure key; and anything written
with escapes inside it.

So what an endpoint says can carry, of a key that is not the node's own
for it:

- a piece of a key followed by any character not of a key, in any
  framing, as one cut off inside an escape that follows it is;
- a key split by a line break, or by the end of a JSON string;
- keys of shapes not listed above: `gsk_`, `xai-`, `pk-`, `pa-`, `ghp_`,
  an Azure key of 32 hex digits, a Cohere key of 40 characters, an AWS
  secret access key;
- the value of a JSON field named `api_key` or `token`, or of an echoed
  `api-key` or `x-api-key` header, a Basic credential shorter than 16
  characters, a URL-encoded `api-key%3D…`, a lower-case `bearer`, and a
  key straight after a letter;
- a piece of another key that an endpoint sends as all it has to say,
  of the length it says; and a key with a byte in it that is no
  character.

And what is no key can be taken out: a word of 16 characters or more
after `Bearer` or `Basic`, as in `Basic authentication_required_here`,
and the end of what is not known whole, if it is a run of a key's
characters, as `try again later` loses `later`.

The 20 seconds cut the other way too: something in front of an OpenAI
endpoint that answers `model_not_found` or `invalid_api_key` for a moment,
in OpenAI's own form, costs 20 seconds of `model_unavailable`. Nothing
reloads a node's settings while it runs, so most faults of setup are put
right by starting the node again. Meanwhile
another node may be able to answer, and which node embeds depends on the
request:

- A search is embedded for by the node it reaches. If that node cannot
  use the model, and another holds the tenant, it sends the search on to
  the holder, once, and answers with the holder's answer if the holder
  searched in full; otherwise, as when nobody holds the tenant or the
  holder cannot be reached, with its own. A search sent on is counted
  against the tenant's queries on both nodes. A hybrid search that has its
  answer by the words waits 5 seconds at most for the holder's.
- A write is embedded for by the one node that holds its tenant, whichever
  node it reaches. A holder that finds it cannot use the model answers
  `model_unavailable` and gives the tenant up, unless a restore is running
  on it, and no more than once a minute for each tenant: taken again within
  that, by a write that needed no vector, it keeps the tenant and refuses; other writes of that tenant under way there at that moment are
  told to try again, or that their outcome is unknown. A node that knows
  it cannot make a vector a write needs does not take a tenant nobody
  holds for it (nor, for a minute, one it gave up for that model), but answers `model_unavailable` and leaves it for a node
  that can; once one has taken it, the others send its writes on to it.
  So such writes go through once one reaches an able node; with none able,
  each is refused, and the lease moves no more than about once a minute for
  each node. A fault met in using a model stands for 20 seconds, after
  which a node tries it again, which is how it finds it was put right. Writes that need no
  vector made, those that bring their own and deletes among them, are made
  as ever. `vellev_embedding_models_unusable` on a node's `/metrics` counts
  the models it has been asked for and cannot run.

So the Rust client does not treat the two alike. A write answered
`model_unavailable`, of which nothing was applied, is asked of each
address it has not yet asked, once and at once, and of none again. It
fails as `model_unavailable` unless one of them makes it or refuses it for
good. Sending it again later, as the same request, may reach a node
that can make it.
A search is asked of every other address the client knows first, at once,
and then tried again as it is after `unavailable`, with the same tries and
waits, failing with `model_unavailable` only when they are spent. A client
given one address, a load balancer's or a service's, is so sent to another
node by whatever is behind that address, and needs no more than that; the
nodes' own addresses only find a node that can sooner.

A hybrid search that cannot embed its text ranks by the words alone
instead, and says `degraded`, with why in `degraded_by`: `unavailable` or
`model_unavailable`, as it would have been refused. A Rust client of one
address gives that answer as it comes. One of several, told
`model_unavailable`, first asks each address it has not yet asked, once and
at once, and gives the first answer ranked in full, or failing one the
answer by the words. Each is given `Options::better_within` to answer, two
seconds unless set otherwise: a node that takes longer to embed a text
does not get to better the answer, and with none no address has time to.
The
address that answered in full is the one asked first from then on.

A collection can only be made with a model this release runs: for a local
model, one of those fastembed lists, at its own size; on Bedrock, Titan
text embeddings v2 at 256, 512 or 1024 dimensions. Anything else is the
request's fault, `invalid`, as is whatever else is wrong with the schema,
which is said first; a release that knows more models may be running on
another node during a rolling deploy, and answers for itself. Making again
a collection that is there exactly so changes nothing, as ever, and one
that is there otherwise is a `conflict`, whatever the model. What only
using a model shows, such as an endpoint that refuses the node, is found at
the first write.

A request is sent at most as many times as the client has tries
(`Options::attempts`) and one less than it has addresses, each for no
longer than its timeout, with a wait before any address is asked again
that doubles up to five seconds; a node that turns a request away with
`Retry-After` is waited on that long, up to a minute: the same node for a
tenant asking too much (429), and for a node too busy to answer a read
(503) after any other address has been asked first. A client given
`Options::turned_away_for` is not held to its tries by a node that turns
it away: within that time it goes on asking.

### How a node embeds

What is set per node, each with its default:

| Setting | Default | What it is |
| --- | --- | --- |
| `VELLEV_LOCAL_MODEL` | `BAAI/bge-base-en-v1.5` | The node's own local model, which a collection may always name. Blank for none. |
| `VELLEV_LOCAL_MODELS_ALLOWED` | none | The other local models collections may embed with, by name. |
| `VELLEV_LOCAL_MODELS` | 2 | How many local models are loaded at once; one of the places is the node's own model's. |
| `VELLEV_LOCAL_MODEL_IDLE_SECS` | 900 | How long a local model other than the node's own goes unused before it is let go. |
| `VELLEV_LOCAL_THREADS` | all cores but one | The threads a local model runs on at most; a lower number leaves more cores to searches while the node embeds. From 1 to 1024, and never more than the node has cores. |
| `VELLEV_BEDROCK_REGIONS` | the node's own | The regions collections may embed through Bedrock in, five at the most. Unset, it is `AWS_REGION`, or `AWS_DEFAULT_REGION` if that is unset or blank, read from the environment and nowhere else; with neither, none. Set but blank, in the environment or on the command line, it is none, the node's own included. |
| `VELLEV_EMBED_QUERY_SECS` | 10 | How long a search waits for its text's vector; 120 at the most. |
| `VELLEV_EMBED_DOCUMENTS_SECS` | 60 | How long a model may make nothing for anyone before a write waiting on it is given up on. |

A collection names the model it embeds with; a node has no model that
collections embed with unless they say. A node told what it cannot do
does not start: a local model the release does not run, other local
models allowed when it has room for its own alone, more than five
regions, or a search kept waiting more than two minutes. One that allows
more local models than it has places for starts, and says so in its log:
a collection whose model there is no place for waits for another to go
unused. A region is the same region however it is cased and whatever
space is about its name, in the setting and in a collection alike; named
twice, it is counted once.

A collection can be made only with what its node is set up for: a local
model that is the node's own or one it allows, and Bedrock in a region the
node calls. Anything else is `invalid` when the collection is made. A
collection that is there already, on a node since set up otherwise, is
kept: its searches and writes are `model_unavailable` with `reason:
"setup"` until the node is set up for it again.

A local model is loaded when first used, if the node has a place for it,
and is `unavailable` (503) while it has none. `bge-base-en-v1.5` takes
some 840 to 1,010 MB of memory while it runs; a model let go may not give
its memory back to the operating system. A node keeps what it knows of
64 models served elsewhere at the most, an endpoint or region with a
model name and a size being one model: with 64 in use at once, a request
for another is `unavailable` until one is no longer in use.

What holds on a local model:

- One thread runs the model, a run at a time. The model is given the
  texts of a run padded to the longest of them, so a run costs its texts
  times the longest, in tokens. The node does not count tokens: it
  counts bytes, a byte being a token at the most, up to the 512 tokens a
  model reads of a text. A run is of as many texts, in the order they
  wait, as come to 2,048 so counted: 32 texts of up to 64 bytes, 8 of
  256, 4 of 512 or more; and of one text at the least. A text is
  counted as it is sent to the model, with what its collection puts
  before it: the 57 bytes `bge-base-en-v1.5` has before a search make a
  search of 48 bytes one of 105, of which 19 go to a run, and only a
  search of 7 bytes or fewer one of "up to 64".
- Such a run takes about a second of the densest text there is, a token
  to the byte, as rows of JSON, digits and punctuation nearly are; and
  less of prose, a fifth of a second for 32 texts of 64 bytes or 8 of
  256, up to a second for 4 of 2,048 bytes or more. That is
  `bge-base-en-v1.5` in a release build on an Apple M2 Max of 12 cores,
  busy with other work at a load of 11 to 24: 0.63 to 1.0 seconds for
  the densest runs there, and 0.74 to 1.2 on the same machine busier
  still. It is a measurement, and a slower machine takes longer.
- Searches go first. While a write waits, it has a run after every two
  runs of searches: so searches, however many and however fast they
  come, leave writes one run in three.
- A search waits for the run under way; then for as many runs of
  searches as it takes to come to its own, all tenants' searches being
  in one line, first come, first served, and a run holding what any run
  does; and, while a write waits, for a run of writes after every two
  of those: one more or one fewer by how many runs of searches the
  write has waited through already when the search comes, and a search
  that comes when the write has waited through two waits for the
  write's run though no search is ahead of it. So, with a write
  waiting, a search behind 254 searches of up to 64 bytes as sent waits
  8 runs of searches and 3 or 4 of writes; one behind 249 searches of
  105 bytes, as searches of 48 are with the default model, 14 and 6 or
  7; and one behind 63 searches of 512 bytes or more, 16 and 7 or 8.
  Measured on the machine above: beside 8, 40 and 64 searchers in a
  closed loop with short searches, and a write, the slowest search
  took about a third of a second, half to two thirds, and one to one
  and a third; busier still, up to 1.4 and 2.2 seconds for 40 and 64.
- Writes are served first come, first served, whoever's they are, and no
  text is passed over for one behind it.
- A write is given up on, as `unavailable`, when it has waited for
  `VELLEV_EMBED_DOCUMENTS_SECS` with the model not at work: not for how
  long it waits its turn or how long it takes. Only a vector made, for
  anyone, is the model at work. A load is not, but the time a load takes
  that ends with the model loaded is not held against those who wait,
  nor that of a load under way, up to the ten minutes a load is given.
  The time of a load that fails, of a run that fails or panics, and of
  callers arriving, is held against them: a load that fails is taken
  back from the time it was given while it was under way. So a write
  waits out a load under way, and is given up on within
  `VELLEV_EMBED_DOCUMENTS_SECS` of the load failing; a load is excused
  for ten minutes at the most, so that is within ten minutes and
  `VELLEV_EMBED_DOCUMENTS_SECS` of the model last being at work. A load
  that never ends is so given up on eleven minutes after it began, with
  the default of a minute. A node fetching its model with no network so
  gives up on writes, and does not keep them for as many loads as there
  are writes ahead. A
  write that arrives while the model loads waits for it, however many
  arrive. A search does not: it waits its ten seconds, so searches made
  during a load longer than that, as the first fetch of a model is, are
  `unavailable` until the load is done.
- A run the model fails fails the writes with texts in it, and no others.
- A text is cut to its first 51,200 characters before it goes to a local
  model. No model here reads more than 512 tokens of a text, so for
  most texts nothing a model would have read is lost. A text's vector
  can differ from what the uncut text gave before only where its first
  51,200 characters, short of any word the cut splits, come to fewer than
  512 tokens, as where much of them is what a tokenizer makes one token
  of or none: unbroken runs of more than a hundred letters and digits,
  such as long hex, which are one token each whatever their length; and
  white space, control characters and characters of no width, which are
  dropped.

What holds on Bedrock and HTTP endpoints:

- A node has ten calls to Bedrock at once at the most, shared equally
  among the regions it calls and among every size of Titan in a region,
  each region with a call kept for searches at the least. For one to
  five regions, a region has 10, 5, 3, 2 or 2 calls, of which writes
  have 8, 4, 2, 1 or 1: so three regions have nine calls between them
  and four have eight. One region that is slow or has stopped holds its
  own calls and no other region's, and a search does not wait behind a
  write's texts.
- A region that could not be reached at all is not tried again for five
  seconds: texts meant for it meanwhile fail at once. So is one whose
  call a caller gave up on after thirty seconds unanswered, which a
  search given ten seconds never does: a region that has hung is found
  out by writes, and searches of it each wait their ten seconds until
  one is. A call that is slow and being tried again, and would
  have been answered, is taken for the same if its caller gives up on
  it then. A region that answers, though it be to refuse, deny or
  throttle, has been reached.
- A node with no AWS credentials, or with credentials set up wrong, is
  `model_unavailable` with `reason: "setup"`, and nothing is said of the
  region. On a machine that has its credentials from the instance
  metadata service, that service not being there to connect to for a
  moment reads the same, as a `setup` fault that stands for 20 seconds
  and then clears by itself when the service answers; one that is
  connected to and does not answer in time is a failure that may pass,
  and nothing stands.
- A write is given up on only when Bedrock in that region, or the
  endpoint, has answered no text or batch with its vectors, for anyone,
  for `VELLEV_EMBED_DOCUMENTS_SECS`. A refusal, or being told to wait and
  ask again, is not an answer. A single text or batch that takes longer
  than that by itself, with no other being answered, is given up on.
- Every HTTP endpoint is reached through one client. A batch is given
  two minutes at the most, every try included: a write alone on an
  endpoint is given up on before that, by the rule above.

A search's vector is kept by the text the model was sent, the
collection's prefix included: collections that word a search alike share
it, and others do not. The 1,024 first asked last are kept, of texts up to
1,024 bytes. Searchers that wait on the same text are all told what the
first of them is, a failure as much as a vector; a failure is not kept,
and the next to ask asks the model.

What is not promised:

- Fairness between tenants on a local model. Writes are first come, first
  served: a tenant that sends a great deal is ahead of whoever comes
  after, and their write waits for all of it. All tenants' searches share
  one line too. A scheduler that shares a model among tenants is not in
  this release.
- That a search is answered within its ten seconds whatever others
  search with. Long searches from anyone delay everyone's: four to a
  run, with a run of writes after every two. Beside 40 searchers in a
  closed loop with searches of 2,048 bytes, searches fail at the ten
  seconds: measured on the machine above, a short search beside them
  took 5.4 to 9.2 seconds with no write waiting, and with a write
  waiting too, and the machine busier, 32 to 152 searches failed at
  the deadline in each run of the measurement.
- That bulk loading through a node is fast while it is searched. A run
  is sized for the densest text, so a run of prose is a quarter or so
  of what the model could take in the same time; and with searches
  always waiting, writes have one run in three, each holding as much
  less than a run of 32 texts did. For prose of 65 to 2,047 bytes that
  is up to about five times slower than the model could go, the most
  for texts of a little over 400 bytes. With no searches waiting, bulk
  loading is unchanged: the same texts in more runs, each as much
  shorter. Measured, a write of 320
  rows of JSON of 256 bytes took 60 to 92 seconds beside 16 searchers
  in a closed loop, whose slowest search took 3.4 to 5.0 seconds. Load
  in bulk by embedding outside the node and sending the vectors with
  the objects, to a collection whose clients supply them.
- That a write is refused quickly when a model has more to do than it
  can. It waits its turn, however long, while the model works; a client
  that will not wait gives up by its own timeout, and what it sent is
  then not embedded.
- That a write behind runs the model fails is not given up on. A run
  that fails is not the model at work: should every run ahead of a write
  fail for `VELLEV_EMBED_DOCUMENTS_SECS`, as with texts the model cannot
  take, the write is given up on though the line was moving. Likewise a
  single run that takes longer than that by itself.
- Anything of Bedrock's quota for the account, which every node and
  everything else that calls Bedrock with it shares, or of how fast an
  HTTP endpoint answers.

Before you upgrade to this release:

- A key in `VELLEV_EMBEDDING_KEYS` must be sixteen characters or more
  with no space in it, or the node does not start: a node that starts
  today with a shorter one would not. Leave the key out if the endpoint
  needs none.
- A search now waits ten seconds for its text's vector, not two minutes.
  A node whose model takes longer than that to come to one search, as a
  local model on a machine with few cores under long searches or a large
  write may, will answer `nearest` as `unavailable` and `hybrid` by the
  words alone: set `VELLEV_EMBED_QUERY_SECS` to what it needs, up to 120.
- Searchers that wait on the same text are now all told the first
  asker's failure, at once. Before, each waiter in turn asked the model
  again when the one before it failed.
- A node embeds through Bedrock only in the regions it is told, or in
  its own: set `VELLEV_BEDROCK_REGIONS`, or `AWS_REGION`, before
  upgrading a node whose collections embed in a region that is neither.
  Collections in other regions are kept, and are `model_unavailable`
  until the node is told of the region.
- A collection's Bedrock model must be named `amazon.titan-embed-text-v2`
  or `amazon.titan-embed-text-v2:0`, exactly. Any name that began with
  the first was taken before; a collection made under another such name
  is kept, and is `model_unavailable` (`reason: "build"`) from this
  release on.
- A node has fewer calls to Bedrock at once. Before, every model a
  collection named, in each region and at each size, had ten of its own,
  none kept for searches: a node with Titan at two sizes in one region
  had twenty, and one calling five regions fifty or more. Now a node has
  ten in all, shared among its regions and among every size in a region:
  writes have 8 of them on a node that calls one region, and 4, 2, 1 or
  1 in each of two to five.
- A write through Bedrock or an HTTP endpoint is given up on sooner when
  nothing is answered. Before, a call to an endpoint had two minutes in
  all and each text sent to Bedrock two minutes. Now a write alone on an
  endpoint or a region is given up on once nothing has been answered
  with vectors, for anyone, for `VELLEV_EMBED_DOCUMENTS_SECS` (60): the
  two minutes a batch or a text is given are an upper bound that a write
  alone does not reach. A write of many batches is no longer bounded as
  a whole.
- A node runs its own local model and no other unless told: set
  `VELLEV_LOCAL_MODELS_ALLOWED` to the other local models its
  collections embed with, and `VELLEV_LOCAL_MODELS` to as many as should
  be loaded at once.
- A node keeps what it knows of 64 models served elsewhere at the most,
  a model being an endpoint or region, a model name and a size. With 64
  in use at once, a request for a sixty-fifth is `unavailable` (503)
  until one of them is no longer in use.
- A run of a local model is smaller: as many texts as cost what 32 of
  64 bytes do, where it was 32 texts whatever their length. Loading in
  bulk through a node while it is searched is slower for it, as above.
- A text longer than 51,200 characters is cut before a local model is
  given it, as above.

## Vector search

A layer with up to a few thousand vectors is scored exactly. Above that a
query is shortlisted by one-bit codes and the shortlist rescored with the
full vectors. A segment holding more than 200k vectors of a collection,
which only a merge produces, gets a clustered index instead: k-means
clusters of RaBitQ-style codes, scanning as few clusters as hold 97% of the
true nearest ten of sample queries, built when the segment is written and
kept in a file beside it. A filter is applied during the scan, so results
are exact with respect to it.

A segment's vectors live in a column file of their own, read in place
from the node's local copy of the store (`VELLEV_CACHE_DIR`, set in the
image) or from a `file://` store's own files, so memory goes on codes and
properties rather than on the vectors themselves; only a node with neither,
which is no way to run one, holds every vector in memory.

```sh
cargo run --release -p vellev-index --example clustered_bench -- 200000 768   # the index alone
OBJECTS=1000000 cargo run --release -p vellev-storage --example vector_scale  # commit, flush, merge, search
```

## Audit log

Every operation only an admin key may do (the tenants and their keys, restore
points, the restore window, restoring and backing up) is written to the node's log as one JSON
line with the target `audit`, by the node that received the request,
from its answer: so a refusal is written as well as a success. A request the
node never answers (the client went, or a handler failed) is written as
`cancelled` with status 0, as it may have been done; one the node cut off
while handing over is written with the status of the `uncertain` answer it was
given. One the node turns away while it is stopping, before it is taken on, is
not written: nothing was done.

| field | holds |
|---|---|
| `actor` | the admin key's name (`VELLEV_API_KEY_NAMES`), or `admin-N` for the Nth key in `VELLEV_API_KEYS` (blank entries not counted) with none; `tenant:<id>` for a tenant's key refused on an admin route |
| `action`, `method` | the route as written in the API's description, and the HTTP method |
| `tenant` | the tenant the route acts on (as the router read the path), `invalid` if that cannot be a tenant's name, empty for the routes of tenants as a whole |
| `outcome`, `status` | `ok`, `unauthorized`, `forbidden`, `not_found`, `refused`, `error` or `cancelled`, and the status behind it (0 for cancelled) |
| `request_id` | the client's `x-vellev-request` if it sent a UUID, else one the node made; the client picks it, so it is a correlation id and not unique or trusted (a replayed request repeats it) |

The log's own `timestamp` says when. A body, a search text, a key, a part of
one and a hash of one are never written.

Name each admin key: `VELLEV_API_KEY_NAMES=ops,ci` for `VELLEV_API_KEYS=k1,k2`,
in the same order of the keys that are used (a blank entry in `VELLEV_API_KEYS` is not a key and takes no name), each of at most 32 characters of `a-z`, `0-9`, `-` and `_`
and none the same; fewer names than keys leaves the rest `admin-N`. A bad or
repeated name stops the node at start-up and the message says which place
it is, not what it holds. Names are not secrets, so they are set as any other
setting, with `--secrets-fd` as well (the pipe takes only the database URL and the keys). A name that is a key is refused. **An unnamed key's label is its place
in the list, so it changes if the list is reordered**; name them.

A restore for a tenant another node holds is sent on to it: both write an
event, with the same `request_id`. A duplicate is accepted; a missing event is
not.

A request with no key at all, or with a key that is nobody's, is no
operation anyone did, so it is no event: it is counted in
`vellev_unauthenticated_requests_total` and `vellev_unknown_key_requests_total`
and written of, with the number kept back, at most once a second (target
`probe`). Where the logs go, and how long they are kept, is the log
shipper's: the node keeps no audit store of its own.

## Metrics

Set `VELLEV_METRICS_LISTEN` (for example `0.0.0.0:9464`) and a node serves
`GET /metrics` there for Prometheus, unauthenticated: put it on an address
only the scraper reaches. It must not be `VELLEV_LISTEN`'s, and the API's
port never serves metrics. Unset, no metrics are served.

- `vellev_build_info{commit}`: always 1; the commit the node was built
  from, as the image's build was told it (`--build-arg VELLEV_COMMIT`), or
  `unknown`. `vellev commit` prints the same.
- `vellev_request_seconds{route,method,status}`: each request to a keyed
  route, whole.
- `vellev_request_body_bytes{route,outcome}`: the size of each such
  request's body, in buckets of 1, 16 and 256 KiB and 1, 4, 8, 16, 24 and
  32 MiB, to see how near callers come to the limit on a body. `outcome`
  is `too_large` for a 413, which a write refused for what it would hold
  in memory is too, whatever its body's size, `error` for any other
  refusal or failure, and `ok` otherwise. A body that declares its length
  counts at that length, read or not, as far as one byte over the limit;
  one that declares none counts as what was read of it when the answer was
  made, which is short of its size where the request was answered before
  all of it was read. Requests with no body are left out, and one sent on
  to another node is recorded by both.
- `vellev_stage_seconds{route,stage}`: the stages a request passes
  through. `auth` finds a tenant key's tenant (an admin key has no
  lookup); `body` receives and parses a JSON body; `reader` finds what a
  read is answered from, opening a tenant if it must; `embed` embeds a
  query's text; `turn` waits for one of the node's read turns; `queue`
  waits, with a turn, for a thread; `read` is the search, page or count
  itself; `serialise` runs from the read's end to the response being
  made. Both this and `vellev_request_seconds` have buckets from 0.1 ms,
  doubling, to 3.3 s, and an edge at 0.5, 1, 2, 5, 10 and 25 ms.
- `vellev_search_work{route,kind}`: what each read did, so that a costly
  search can be told from a starved one: rows scored exactly in the
  memtable (`exact_memtable`) and in segments (`exact_segments`), rows a
  clustered index estimated (`estimated`), and the keyword leg's
  `postings` read and `keyword_rows` scored.
- `vellev_filter_selectivity{route}`: the share of the rows a filtered
  search searched that its filter allowed.
- `vellev_key_lookups_total{outcome}`: tenant keys answered from what the
  node remembered, looked up with the coordinator, joined to a lookup
  already under way (`shared`), or turned away as `busy`. A key is looked
  up once however many ask for it at once, and a key in use is looked up
  again two seconds before it is due, answered from what is remembered
  meanwhile; nothing is answered from memory longer than ten seconds
  after the lookup that gave it.
- `vellev_hand_over_waits_total{outcome}`: waits of a write for a node that
  was stopping to let its tenant go: `let_go`, or given up as the time was
  up (`timed_out`), too much waited already (`no_room`) or this node was
  stopping too (`stopping`). A write whose caller leaves is not counted, and
  one that waits for one node after another is counted for each.
- `vellev_hand_over_waiting_bytes`: the bytes of the writes that wait so now,
  each counted as at least 64 KiB.
- `vellev_tenant_opens_total{kind}`: tenants opened as their `writer` or as
  a `copy` to read from.
- `vellev_read_copy_reopened_total`: copies a node keeps for reads that it let
  go because they were ahead of what the coordinator says is committed, as
  after the coordinator's database was restored to an earlier time and
  written on from there. The next read opens the copy afresh. At most one for
  each tenant in a minute; a read that needs the committed state, within the
  minute of one, is answered with a 503.
- `vellev_reads_in_flight` and `vellev_reads_waiting`: reads holding a
  turn, and waiting for one, now.
- `vellev_reads_in_flight_at_start`: a histogram with one observation for
  each read, made when it is given its turn: how many reads had a turn
  then, its own included (buckets 1 to 256, doubling). It shows bursts
  that are over before a scrape. A bucket holds the reads that began
  among that many or fewer, so the share of reads that began among more
  than 8 is `1 - rate(vellev_reads_in_flight_at_start_bucket{le="8"}[5m])
  / rate(vellev_reads_in_flight_at_start_count[5m])`.
- `vellev_unauthenticated_requests_total`, `vellev_unknown_key_requests_total`:
  requests with no key, and with a key that is nobody's (see the audit log).
- `vellev_store_errors_total{operation,kind}`: requests to the object store
  that failed, each try of one counted. `operation` is `get`, `put`,
  `head`, `list`, `delete` or `abort`; `kind` is `timeout` (no answer in
  time), `missing` (the file was not there, often an expected answer) or
  `other`. Alert on `timeout` and `other`.
- `vellev_coordinator_errors_total{operation,kind}`: requests to the
  coordinator's database that failed in the database or the connection
  (a fenced lease or a refused commit is an answer, and is not counted).
  `operation` is `acquire`, `renew`, `release`, `commit`, `read` or
  `other`, which is every other call; `kind` is `timeout` or `other`.
- `vellev_embed_seconds{provider,path}`: a histogram of each call to an
  embedding model, by who runs it (`local`, `http`, `bedrock`) and what it
  is for (`search`: a query; `write`: documents to store, all of a write's
  texts in one call). Timed where the model is called, so a query answered
  from a vector kept, one that waits for another's, and blank text, which
  ask the model nothing, are not counted; a call that fails is, as slow as
  it was. A search's `embed` stage in `vellev_stage_seconds` is the whole
  wait, kept or not.
- `vellev_writes_waiting_for_vectors` and
  `vellev_oldest_write_waiting_for_vectors_seconds`: the writes waiting now
  for their vectors to be made, before they are committed, and how long the
  one longest waiting has waited, zero with none. `vellev_embed_seconds`
  counts a call only once it ends; these show a wait as it goes on. Vectors
  asked for as a write is committed (those that could not be made before,
  or a text not foreseen) are not counted in either.
- `vellev_lease_changes_total{change}`: the leases on tenants this node
  took (`acquired`), lost (`lost`: its renewal was refused or ran out, or
  its writer could write no more) and gave back (`released`: a tenant let
  go, dropped or shut down), each lease once; a lease counted lost is not
  counted again as given back. A node that keeps losing tenants shows as a
  rate of `lost`.
- `vellev_commit_seconds{kind}`: a histogram of each try of a commit to the
  coordinator, from handing it over to its answer (or to the bound that
  gave it up), by `kind`: `write` (a write's log file), `flush`, `curves`,
  `merge` or `restore`. A retried commit counts each try, and a refused one
  counts too: a database slow to say no is slow. It is the database's and
  the network's time, not the whole write's.
- Backups (DW-667). A node reads, after each pass of its backup loop, how
  long every tenant of the cluster that holds data has gone without a
  backup, from its last or from its first commit kept if it has had none,
  so these are the cluster's whichever node is scraped, and are not there
  until the first pass has run:
  - `vellev_backup_tenants`: tenants that hold data.
  - `vellev_backups_overdue`: of those, how many have gone over twice
    `VELLEV_BACKUP_EVERY_SECS`: counted of every tenant, not only the ones
    named below.
  - `vellev_backup_oldest_age_seconds`: the longest any has gone.
  - `vellev_backup_age_seconds{tenant}`: the 20 that have gone longest, and
    only those: a tenant has a series while it is among them.
  - `vellev_backup_pass_seconds`: how long the node's last pass took (one
    that takes over half of `VELLEV_BACKUP_EVERY_SECS` is warned of in its
    log), and `vellev_backup_longest_seconds`: its longest backup, absent
    if the pass made none.
  - `vellev_backup_failures_total{stage}`: backups that failed, by
    `claim`, `backup` (the files, the record and the look after it),
    `prune` and `ages` (the read above); a tenant removed meanwhile or with
    nothing to back up is not one.
- `vellev_cache_bytes`, `vellev_cache_entries`: the finished files in the
  cache directory (`VELLEV_CACHE_DIR`), not those part written nor a
  merge's spills, a file with two names once, found by walking it every
  minute from a thread of its own; `vellev_cache_walk_age_seconds` says how
  long ago. Nothing is reported until the first walk is done, and neither
  of the two while the directory cannot be read (a directory that holds
  nothing reports 0). With the cache's size limit (`VELLEV_CACHE_MAX`) the
  bytes stay near the limit once the cache is full, and fall as files are
  evicted or deleted. `vellev_cache_budget_bytes` is the limit as
  resolved, `vellev_cache_evictions_total` and
  `vellev_cache_evicted_bytes_total` count the files taken away and their
  bytes, `vellev_cache_writes_skipped_total` the files not copied for want
  of room, or while the directory is being walked (the first walk after a
  start, or another process's: a figure that climbs for long says the
  limit is too small for what is read, or the directory busy), and `vellev_cache_held_unnamed_bytes` the bytes of files this
  process maps whose names are gone, which count inside the limit, as of
  the last pass. The counters read 0 from the first scrape, before the node
  has reached Postgres and made its cache; the budget is reported once it
  is made.
  `vellev_cache_disk_free_bytes` and `vellev_cache_disk_bytes` are the room
  and size of the file system it writes to, spills and all: alert on the
  room, as a full disk stops the cache writing.
  `vellev_cache_copy_failures_total` counts the copies (and links of one
  to a new name) the disk refused or did not answer in time; merges'
  vectors as they are gathered or read back to go up are counted apart
  (`vellev_merge_spill_failures_total`), a turn to write a copy that is
  not had is left out, and files not copied for want of room are in
  `vellev_cache_writes_skipped_total`.
  `vellev_cache_vectors_held_total` counts the times a segment's vectors
  were held as built or in memory, their copy taken away each time it was
  fetched; and `vellev_cache_loading_wait_seconds` how long each wait for
  a turn to read or write a whole large file took.
  None are reported on a node with no cache.
- Recall of real searches, with `VELLEV_RECALL_SAMPLE` above 0 (see
  "Sampling recall" below; nothing here is reported without it):
  `vellev_recall_sample_share`; `vellev_recall_samples_total{outcome}`;
  `vellev_recall_ratio`, a histogram of each scanned sample's recall (not of searches that were exact by construction);
  `vellev_recall{tenant,collection}`, the mean recall of the last six
  hours' compared samples, for the 100 worst of those with at least 20;
  `vellev_recall_pair_samples_total{tenant,collection,outcome}` and
  `vellev_recall_last_compared_age_seconds{tenant,collection}` (for those
  compared since the node began) for the 200 most lately sampled; `vellev_recall_pairs_not_tracked_total`;
  `vellev_recall_worker_up`, `vellev_recall_worker_panics_total`,
  `vellev_recall_samples_queued` and `vellev_recall_oldest_queued_age_seconds`
  (only while a sample waits) for the scan thread, and
  `vellev_recall_last_sample_age_seconds` (once it has finished one).

### Sampling recall

A search shortlists, so it can miss a near neighbour, and the benchmark
that says how often does it on a fixture. `VELLEV_RECALL_SAMPLE` (a share
from 0 to 1, default 0, which starts nothing) has the node run that share
of its `nearest` searches again exactly, in the background (and the
vector leg of its `hybrid` searches: the nearest `candidates` the leg
offered for fusing, not the fused answer, which the words reorder), and compare
the nearest ten each found. A row of the search as near as the exact tenth
agrees, as rows at one distance are as much the nearest as each other.

What it costs: a search pays for one random draw, and the few drawn pay
for a copy of the query and the ids found. The exact run is one thread
that looks at about 256 KiB of vectors at a time, lets go of the partition
between, and sleeps nine times as long as it worked, so about a tenth of
one core's time (it sleeps after every step, the last too, up to 50 ms), and
readers and writers wait for at most a step: the rows 256 KiB of vectors
cover, about 85 of 768 dimensions, which took 0.7 ms at the longest in a
debug build (printed by the storage test, not asserted). The query vector
is held in memory only, never logged or written; the sample is queued
after the search has let go of the partition, the vector moved, not copied.

What it does not say, and how that shows:

- A partition that changes while a scan is under way (a write, a flush, a
  merge) gives no true answer, so the sample is dropped as `moved`. Any
  write moves it. Recall is therefore measured where the data is still;
  a tenant written continuously mostly yields `moved`, and
  `vellev_recall_pair_samples_total` shows it: alert on a tenant that is
  sampled and not compared for a day, which is blind, not well. The recall
  is a mean over six hours, so a tenant that is written to every few
  minutes and yields a quarter of its samples still reports one.
- Past 200 tenants' collections sampled at once, the one idle longest is
  forgotten, with its counts, to make room (`vellev_recall_pairs_not_tracked_total`).
- A search that scored every row it could (a small collection, or a filter
  that leaves few) is exact by construction and counted as `exact`, not
  averaged in. A search with its own `oversample`, or a `limit` above 100,
  is `custom`: the caller chose its recall.
- A tenant keeps at most 4 samples queued, and the queue 64; the rest are
  `dropped`. A sample that waits 5 seconds, or a scan that takes 5 minutes,
  is `stale`. A collection whose rows, in every layer, hold more than
  `VELLEV_RECALL_SAMPLE_MAX_BYTES` of vectors (4 GiB) is `too_large`,
  known before a row is read.
- Only `nearest` is sampled; a hybrid search's vector leg is not yet.

A hybrid search counts as the default configuration, as a `nearest` one
does, when it names no `oversample` (and offers at most 100 `candidates` for
fusing, which the node's default limits ensure); otherwise it is `custom`. Both kinds of search on one collection
feed that collection's one recall figure, as both run on the one index; a
hybrid search's own oversample is smaller for a large `limit`, so a
collection that gets both is read as the mix of the two.

### Recall on real embeddings

The default rescore budget is held to a recall gate on real embeddings,
`crates/vellev-storage/tests/recall_fixture.rs`. It is ignored in the
per-commit run; the nightly workflow runs it on a public fixture:

- **The fixture:** 118,609 rows of SQuAD 2.0 (paragraphs and their
  sentences) and 500 of its questions, embedded with BAAI/bge-base-en-v1.5,
  the questions with the model's query prefix. It is published as the assets
  of the release `fixture-recall-squad2-bge-base-v1`, not committed;
  `scripts/recall-fixture/SHA256SUMS` holds the checksums CI checks it by.
- **Its licence:** SQuAD 2.0, by Rajpurkar, Jia and Liang, drawn from
  English Wikipedia, is licensed CC BY-SA 4.0, and so is the fixture, an
  adaptation of it: see `scripts/recall-fixture/ATTRIBUTION.md`. It is a
  test input, not part of vellev or covered by vellev's licence.
- **To run it:** fetch and unpack the assets, then

  ```sh
  VELLEV_RECALL_FIXTURE=memories.jsonl VELLEV_RECALL_QUERIES=queries.vectors.jsonl \
    cargo test --release -p vellev-storage --test recall_fixture -- --ignored --nocapture
  ```

- **To rebuild it:** `scripts/recall-fixture/prepare.py` turns SQuAD's JSON
  into `rows.jsonl` and `queries.jsonl`, and
  `cargo run --release -p vellev-embed --example recall_fixture -- DIR` embeds
  them.

## Upgrades

Two releases run side by side during a rolling deploy and after a
rollback. What a release may change to keep that working, for files,
Postgres, the API and between nodes, is in
[docs/compatibility.md](docs/compatibility.md). What to do about restores,
the clocks a cluster goes by, and what must hold before a production
cutover is in [docs/runbook.md](docs/runbook.md).

## Licence

The client crates, `vellev-core`, `vellev-index`, `vellev-api` and
`vellev-client`, are MIT OR Apache-2.0: use them anywhere. The server,
`vellev`, `vellev-node`, `vellev-storage` and `vellev-embed`, is under the
[Functional Source License 1.1](LICENSE.md) with Apache-2.0 as its future
licence: anyone may use, change and run it, for themselves or for their
customers, but not offer it as a service that competes with vellev's own;
two years after each release, that release is Apache-2.0.
Contributions are accepted under the terms in
[CONTRIBUTING.md](CONTRIBUTING.md#licence).

## Releases

The client crates, `vellev-core`, `vellev-index`, `vellev-api` and
`vellev-client`, are published to crates.io under MIT OR Apache-2.0 by
CI: bump the workspace version, then push a tag `v<version>`. The release
runs every CI gate first, refuses to start if any of the crates' versions is
on crates.io from another commit, and publishes them in dependency order. It
needs a `CARGO_REGISTRY_TOKEN` secret allowed to publish new crates. The
server's crates are not published. What each release changes for whoever
uses the crates is in [docs/releases.md](docs/releases.md).

## Simulation

`crates/vellev-storage/tests/simulation.rs` drives random histories of writes,
checkpoints, takeovers and catch-ups with faults injected into the store and
the coordinator, and checks after every step that nothing acknowledged is
lost and nothing unrecorded is visible. A failure prints the shortest history
that reproduces it.

```sh
cargo test -p vellev-storage --test simulation
PROPTEST_CASES=20000 cargo test --release -p vellev-storage --test simulation   # as the nightly run does
```

CI runs `cargo fmt --check`, `cargo clippy -D warnings`, the tests, a licence
check (`cargo deny check`, config in `deny.toml`) and an image build.

Once every check has passed on main, CI pushes the image it built and
started to Docker Hub as `kingsleyh/vellev:sha-<commit>` (linux/amd64). A
release tag names that same image by its version as well, for example
`kingsleyh/vellev:0.2.0`. Pin a deployment to the `sha-` name or a version;
there is no `latest`.

## Instructions per search

A pull request that touches what a search runs is held to the instructions
each of six searches runs, counted under valgrind's callgrind on the pull
request's head and on its base, one after the other on one runner
(`.github/workflows/bench-instructions.yml`). A case may rise by the share
`crates/vellev-storage/benches/limits.tsv` gives it, two per cent to begin
with; raising that share is a visible change to that file, reviewed as any
gate change; the limit applied to a case the base has is the base's, so a pull
request cannot pass by raising its own (the gate's scripts and workflow are
the pull request's own, and a change to them runs the gate and is reviewed). Only the instructions in the bench binary's own code
are counted: libc's memcpy and malloc vary with where a buffer lies, by up to
a per cent of a search, so they are reported and not gated, and a change that
costs only in libc (more allocation, more copying) is not caught by this gate.
The rise is measured against the base, so a run of changes each under its
limit can add up; `limits.tsv` records the counts expected on main, and a
case more than a tenth from them is warned of. The head's bench is built on
the base's code, so a change a new bench needs from the code goes in its own
pull request first. The gate is skipped for a change to nothing a search
runs, and a manual run compares a commit with itself, which shows only that
its counts are the same each time. The base and the head are
each run twice, and the gate fails if two runs of one commit differ by more
than a tenth of a per cent, so a count that is not the same each time is
never believed. Locally:

```sh
cargo build --release -p vellev-storage --bench search_instructions
scripts/bench-instructions/run-cases.sh target/release/deps/search_instructions-<hash> /tmp/ir
```
