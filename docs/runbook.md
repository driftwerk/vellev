# Running vellev: restores, clocks and cutover

What an operator needs to know about restoring tenants, the clocks a
cluster goes by, and what must hold before a production cutover. The
reasons are in the DW-680 design (`dw-680-design.md`, sections 4, 8 and
12); this page says what to do.

## Before a production cutover

None of these is optional:

1. **Every node that may restore a tenant has the head-room for it
   (DW-680, gate M).** Its cost was measured on the largest tenant shape on
   hand (below). Size each node by the rule under "Head-room for a restore".

2. **Cleaning up goes by the commits Postgres holds (DW-681).** Until then
   whether a restore to a point in the window finds its files rests on a
   margin of time alone (see "Clocks", below). No production cutover before
   DW-681 has merged.
3. **The grace stays at its default of one hour** (`VELLEV_GRACE_SECS`)
   until DW-681. Do not lower it. Raise it with the lease and the database
   timeout as the README says.
4. **Every node runs a release with DW-680's restore** before any restore
   from a backup is asked for (see "Rolling deploys and rollback").

## Head-room for a restore

Gate M measured a restore from a backup on the whole driftwerk Weaviate
import in one tenant: 4.3 million objects with 384-dimension code vectors,
8.6 million rows with the import's ledgers, and 9.9 GB of files (2.8 GB of
segments, 6.7 GB of vectors, 0.3 GB of indexes). Loaded, that tenant takes
17.8 GiB of memory on its node.

**These figures are for that full shape, code vectors included: a stress
bound, and the size that matters for a large client hub.** Driftwerk's cutover moves
only its memories and artifacts to vellev; its code vectors stay on
Weaviate, so its tenants are far smaller than this.

A restore costs what it can reuse. The tenant's own backup, taken recently
enough that the segments it lists are still the ones the node holds, reuses
almost everything. An old backup (one whose segments merges have since
replaced), another cluster's, or an adoption reuses nothing.

| On the shape above | Own recent backup (one run, n = 1) | Old backup, another cluster's, or an adoption |
|---|---|---|
| Peak memory, as a multiple of the tenant loaded | 20.5 GiB: **about 1.15× peak** | 37 GiB: **about 2× peak** |
| Memory needed free beyond the tenant loaded | about 0.15× (2.7 GiB) | about 1.1× (19 GiB) |
| Local disk high-water | +0.4 GB (the re-keyed index files) | +7.2 GB (the vectors, and the index files) |
| Time writes are refused | **about 3 minutes** (172 s) | 6 to 7 minutes (350 to 420 s) |
| Read from the backup store | 9.9 GB, about 620 requests | the same |
| Put to the tenant's store, then read back to check | 9.9 GB, then 9.5 GB | 9.9 GB, then 9.8 GB (613 reads) |
| The next backup | copies the whole tenant again: 9.9 GB, about 720 requests, about 3 minutes | the same |

The own-backup column rests on one completed run; the other runs of it on
the shared machine were stopped by the measuring rig's guard against swap
before the restore began, at the tenant's loaded footprint. The other
column rests on two runs of the restore and three of the release before
it, which agree. A backup partly overtaken by merges falls in between. One taken a day of
steady writes before, with 14 of its 16 segments still the node's, peaked
at 22 GiB, refused writes for about 3 minutes, and took +0.9 GB of local
disk.

The times were measured against a local S3 on a USB disk on a shared
machine. They scale with the tenant's size divided by the slower of the
backup store's reads and the tenant store's writes.

**The rule (the owner's choice (i), 2026-10-12):** a restore from an old
backup, from another cluster's, or an adoption is allowed to take about 2×
the tenant's memory. Restore only on a node with **free memory of at least
1.15× the tenant's loaded footprint, beyond what it already uses, and the
tenant's vectors once more free on local disk**. That 1.15× is head-room
to have free, the measured 1.1× with a margin; it is not the 1.15× peak
multiple of a restore from the tenant's own backup above. A restore from the
tenant's own recent backup needs far less, but whether a backup is still
recent in that sense depends on the merges since, which an operator cannot
easily see: plan for the larger figure. A node without that room should
not be asked. Move other tenants off it first, or use a larger node.

To find a tenant's loaded footprint, read the node's process footprint
before and after the tenant loads. `State::resident` reads low.

## Restoring from a backup

A restore from a backup copies every file it needs out of the backup into
the tenant's store under names of its own, and commits a head that names
only those copies. Nothing of the backup comes in under the name it had.
That is what keeps a delete sent before the restore (by a clean, a purge or
a node since deposed), and landing after it, from taking a file the
restored tenant needs.

What follows for operators:

- **A backup that lacks a file is refused, by every cluster.** The restore
  fails as a `conflict` (409) naming the backup and the file. A cluster
  whose tenant still has the file in its own store is refused too: a
  restore takes nothing from the tenant's store. The next backup the same
  cluster takes copies back any file it lists that went, and mends the
  backup; restore from it after that. An older backup whose lost file the
  tenant no longer lists stays broken for as long as it is kept.
- **Every restore copies the whole tenant.** Every flushed byte comes down
  from the backup store, goes up to the tenant's store under new names, and
  is read back once to check that each copy is whole. The tenant's store
  holds the tenant twice until the old files are cleaned, after the restore
  window and the grace. The next backup copies the whole tenant again, and
  the backup store holds it twice for as long as backups are kept.
- **What it loads depends on the backup.** A segment the node already holds,
  under the same name in the backup, whose copy is read back and found to
  be exactly the file the backup sent, is taken as it is: not decoded
  again, and its vectors given to the copy's new name on local disk as a
  link. Any other segment is decoded from its copy, two at a time, beside
  the tenant as the node holds it, and its vectors come down to local disk
  again. See "Head-room for a restore" for what each costs.
- **Writes are refused for the whole restore**; reads are served.
- **A restore that fails leaves the tenant as it was.** Copies it made are
  deleted, or, if its commit was tried and its outcome is unknown, left to
  be cleaned up after the restore window and the grace. Asking again is
  safe. A client that keeps retrying a restore that keeps failing leaves a
  tenant's worth of such copies each time.

## Collections left out of backups

A collection made with `"backup": false` is not held by backups: use it for
data that can be rebuilt, such as vectors of code, where the cost of
keeping it is not worth paying. It needs file format 3 (see
`docs/compatibility.md`), is set when the collection is made, and cannot be
changed after; drop the collection and make it again to change it.

- A backup asked for by hand may differ for that once: `POST
  /v1/tenants/{tenant}/backups` with
  `{"collections": {"code": true, "scratch": false}}` holds `code` and
  leaves `scratch` out. Leaving something out this way also needs format 3.
  Such a backup is not counted by the schedule, which takes its own when
  due. Nor does it stand in for a whole one as backups are pruned: the
  newest whole one holding data is kept, however old, and tiers thin the two
  kinds apart. While a rolling upgrade runs, send such a request only to
  upgraded nodes: an older one reads no body and backs up everything.
- Backup listings and the answers of restores from a backup say what was
  left out, as `left_out`. A restore asked again after its backup was pruned
  is answered without it.
- **After a restore from a backup the collection is not there**, its schema
  included. Make it and load it again from whatever it was built from.
- A restore to a point of the restore window (not from a backup) is made
  from the tenant's own store, which holds everything, and keeps it.
- A segment or log holds every collection's rows together, so a backup of a
  tenant with such a collection keeps copies of its files without it, under
  the files' names with `.lean` after them. A copy is made a piece at a
  time, so what it holds in memory does not grow with the files' size, but
  for a few bytes a row while a vectors file is copied. The
  file is read more than once (from the node's disk if it has it, else from
  the tenant's store), and so is the segment to copy its vectors file. Each
  file is copied once. What is saved is what the backup store holds and is
  sent, and what a restore reads; a row left out still costs its collection
  and id.
- **Continuous backup does not yet leave them out**: with
  `VELLEV_BACKUP_SHIPPING=true`, what is shipped holds them whole.
- The first backup after a tenant gets its first such collection copies the
  whole tenant again, and both sets are kept until the older backups age
  out.

## A restore drill

A backup nobody has restored from is a hope. Run this against a copy of
the cluster with its own coordinator database and tenant store, never the
live one, and never with the live backup store opened for writes: give the
drill cluster the live backup bucket read-only, or a copy of it. The test
`the_restore_drill_brings_a_tenant_back_whole_into_a_cluster_that_has_nothing`
(`crates/vellev/tests/backups.rs`) runs these steps on made-up data.

Every command is `vellev backup --node <url> --key <admin key> --tenant
<tenant> ...`.

1. **Pick the backup.** `list` on the drill cluster shows the backups kept
   under the tenant's name, each with its id, when it was taken and the
   position it was taken at. Write down the tenant's count of objects, and
   a few object ids from both old and recent writes, on the live cluster
   at about that moment (a live tenant moves on, so compare with the counts
   the backup was taken at, not now).
2. **Adopt it** into the drill cluster, which has nothing of the tenant:
   `restore --adopt <backup id>`. Its keys are not carried unless you add
   `--with-keys`; a drill needs none. The answer names the position it
   came from, which must be the one the backup was taken at.
3. **Compare.** The drill cluster's `count` equals the written-down count;
   the ids you picked, from the part flushed to segments and from the
   part that was still in the log, read back with their properties; a
   listing and a search of the collection answer as the live ones did.
4. **Write to it.** One write of its own lands and is counted. A restored
   tenant that reads but takes no writes is not restored.
5. **Time it** from step 2 to step 4, and set it against the restore
   headroom above ("Head-room for a restore"): that is how long a tenant
   of that size is out of service in a real restore.
6. **Throw the drill cluster away.** If its coordinator database was
   restored from a dump of the live one, `vellev coordinator renew-era`
   comes before any node is started on it (see "Collection identities,
   restores and the coordinator's database").

A backup that lacks a file is refused with a `conflict` naming it (see
"Restoring from a backup"); that is the drill finding a broken backup, which
is what it is for. Run it with a recent backup of the largest tenant first.

## Alerting on backups

A backup that has not been made is found by `vellev_backups_overdue`, not
by a failed backup: a node that is down, a tenant no node serves, or a
claim nothing takes leaves no failure to count. These are the rules for
the infra repo, which owns the alerts, and the numbers they stand on:

- **Overdue.** `max(vellev_backups_overdue) > 0` for 10 minutes. It counts
  every tenant that holds data and has gone over twice
  `VELLEV_BACKUP_EVERY_SECS` without a backup (30 minutes at the 15 minutes
  this is to be run at), whichever node is scraped: every node reads the
  cluster's, so the maximum over the nodes is the one to take, and a node
  that has not run a pass yet has no series and says nothing. Which tenants
  is in `vellev_backup_age_seconds{tenant}`, the 20 longest only.
  A tenant never backed up is counted from the first commit the
  coordinator still keeps, and commits older than the tenant's restore
  window are forgotten bar one: with a restore window shorter than twice
  the interval, such a tenant's time stops growing short of overdue and
  it is not counted. The default window is far longer.
- **Gone quiet.** `absent(vellev_backups_overdue)` for an hour on a cluster
  that backs up, as no node is running the loop or none can read the
  coordinator; `increase(vellev_backup_failures_total{stage="ages"}[1h]) > 0`
  says it is the second.
- **Failing.** `increase(vellev_backup_failures_total[1h]) > 0` is a
  warning, not a page: `claim` is the coordinator, `backup` is the backup
  store or a tenant's own, `prune` leaves old backups and costs only space.
- **Reading every record.** Pruning remembers what it needs of each backup
  record and reads only the new ones (DW-1005), for a record whose ETag is
  the MD5 of its bytes. A node's first pass over a tenant reads them all, so
  reads stop growing with the number kept from its second turn, and a restart
  or a new node starts again. `vellev_backup_records_unproven_total` growing
  with every pass means the backup store's ETags are not MD5s (a bucket
  encrypted with SSE-KMS or SSE-C, where SSE-S3 normally keeps MD5 ETags; a
  store on local disk; a record put in parts): passes then read every
  record, as before, and nothing is at risk. Watch
  `vellev_backup_summaries_unfit_total`: growing, it means there is no room,
  as what is kept between passes takes at most 64 MiB, and at most a
  sixteenth of the memory budget, or that the node went over its memory
  budget, which drops everything remembered, of every tenant, so that passes
  read in full again. The limit does not cover a pass while it runs, which
  holds what it knows of all of one tenant's records.
  `vellev_backup_prune_held_back_total` counts passes that deleted
  nothing because a record listed was gone when read (whether or not there
  was anything to delete), or, with something to delete, one read otherwise
  or the records changed under them; once in a while is harmless, every pass
  is not. A remembered record damaged where it lies, its listing unchanged,
  is no longer reported by later passes (the files it listed stay kept): it
  is found when something reads it, as a node does after a restart, a pass
  that reads it again before deleting, or a listing of the backups.
- **Slow.** `vellev_backup_pass_longest_recent_seconds` over half of
  `VELLEV_BACKUP_EVERY_SECS` means tenants are no longer backed up as often
  as that: the pass is behind, and backups it makes late are made later
  still. Alert on it, not on `vellev_backup_pass_seconds`, which is the last
  pass only: a node looks as often as every 30 seconds where tenants are
  backed up often (below), and a pass that finds nothing due takes next to
  no time and overwrites it. The one named is the longest of the last ten
  minutes. `vellev_backup_longest_seconds` says whether it is one tenant. A
  backup claim is held for `VELLEV_BACKUP_CLAIM_SECS`, which must be less
  than the interval (`VELLEV_BACKUP_CLAIM_SECS=660` is to ship in the same
  deploy as `VELLEV_BACKUP_EVERY_SECS=900`).

How often a node looks for tenants due a backup (DW-1085) is not a setting:
it is a tenth of `VELLEV_BACKUP_EVERY_SECS`, no more than 10 minutes and no
less than 30 seconds. A backup is made, once due, within that of being due:
at 15 minutes (`VELLEV_BACKUP_EVERY_SECS=900`) a look is every 90 seconds, and
a backup is made 15 minutes after the last was finished, plus up to a look
(90 seconds) and the time the backup takes; a look every 10 minutes made it
20 minutes. A day is as it was, a look every 10 minutes. A look that finds
nothing due reads each tenant's committed position and takes, and finds it
does not hold, its backup claim, one statement under the tenant's lock, and
once the age of the worst backups: at 90 seconds that is about 7 times as
many as at 10 minutes, so with many tenants watch the coordinator's load
when the interval is set that short. A backup that fails (the backup store
down, say) leaves the tenant due, so it is tried again at the next look: at 90
seconds that is every 90 seconds for each tenant, with a warning in the log and
a count in `vellev_backup_failures_total{stage="backup"}` each time, about 7
times as often as at 10 minutes; an outage of the backup store is that for
every tenant. Looks of nodes are one pass at a time
each, and a tenant's backup claim keeps two nodes from backing it up at
once, as before; a backup not made before the next is due is not made again
beside it.

## A backup asked for twice

`POST /v1/tenants/{tenant}/backups` takes the request name every write and
restore takes, `x-vellev-request`, a UUID. The backup made under a name
keeps the name in its own record, in the backup store, and answers it for a
day after it was taken:

- **Asked again after the first finished:** the same backup is answered
  (`201`, same id and position); nothing is copied or pruned, and the
  schedule's last backup time does not move.
- **Asked again while the first is still being made** (or its tenant's
  backups are being pruned, or a scheduled pass has the claim, and no backup
  carries the name yet): `503`, code `unavailable`, `Retry-After: 5`, saying
  to ask again under the same request. A name whose backup is complete is
  answered `201` even while another holds the claim. It is not a `409`: a client takes a conflict as final and would ask under another name,
  making a second backup. It counts in no backup metric (a claim not taken
  is not a failure), but it is a `5xx` of the route.
- **The same name with other settings** (another `collections` choice):
  `422`, and nothing is made. A name stands for what was asked, not for what
  came of it.
- **The first failed:** no record, so the name is free and the ask makes the
  backup.
- **After a day, or once pruning has removed the backup:** the name is free
  and the ask makes a new backup.
- **With no name:** as before: a backup each time, and `409` while another
  is made.

The client crate names every backup: `Tenant::back_up` and
`back_up_choosing` generate a name for the call and send it on every try, and
ask again, for up to `Options::backup_wait` (an hour by default; it does not
use up the request's tries), while the node says to ask again. **What changes
for a caller of `back_up`, and for `vellev backup take`:** a backup asked for
while another is made no longer fails at once with a conflict; it waits for
the first, up to an hour, and a try sent again after its answer was lost
returns the backup the first made. A caller that wants a backup to go on
being asked for across calls, or a restart of its process, keeps a name of its
own and uses `back_up_as` or `back_up_choosing_as`. One that wants the old
answer sends the request itself with no name. `vellev backup take` prints
nothing while it waits, and gives up after an hour or so with the last
refusal; only a refusal that names the request's own name is waited out that
way, so a node that is unavailable for another reason ends the command as
it did, after a few tries.

Looking for a name lists the tenant's backup records and reads those of the
last day, each time it is asked, before the claim and again under it: a
client waiting out a backup adds one such look every five seconds.

During a rolling deploy a repeat that reaches a node of the release before
makes another backup, as it did: that node ignores the name. Ask for no
backup under a name while one runs, or accept the second.

**Before deploying, check the rules on the `5xx` share of requests.** A client
waiting out a backup sends a try about every five seconds, and each is a `503`
that the node counts in the route's `5xx` class (`vellev_http_requests_total`
with `status="5xx"`), where before it was a single `409`. The backup alerts
here stand on `vellev_backups_overdue` and
`vellev_backup_failures_total` and are not affected. An alert on the `5xx`
share of all requests, or of this route, may see a long backup; read it
before the release and exempt or re-scope it if it would.

## Alerting on continuous backup (DW-668)

With `VELLEV_BACKUP_SHIPPING=true` (off unless set; needs
`VELLEV_BACKUP_STORE`), each node ships every commit of the tenants it
serves to the backup store as it is made. It does so only while every node
registered speaks protocol 4 or later, and logs that it is not while one
does not. Shipping never delays or fails a write: a backup store that does
not answer shows as lag and as `vellev_shipping_failures_total`, and the
writes go on.

- **Lag.** `max(vellev_shipping_lag_seconds)` is how long the commit that
  has waited longest to be shipped, of the partitions a node ships, had
  waited when its last sweep (every `ship_every`, 2 seconds) looked, 0 if
  none waited. It is the time a loss of the primary store would take from
  the recovery point. It is the node's clock against the database's time of
  the commit, so a node whose clock is wrong reads wrongly. Alert on it
  over the recovery point the cluster is to have, for a few minutes.
- **Behind.** `vellev_shipping_partitions_behind` is how many partitions had
  commits waiting. A few are normal under writes.
- **Waiting for a flush.** `vellev_shipping_partitions_waiting_for_flush` are
  partitions with no checkpoint to ship from, whose tenant no node holds
  now: they begin when a node holds the tenant and flushes it. They are
  not shipped, so a tenant left so is not covered; alert if it stays above
  0 for an hour.
- **Stalled.** `vellev_shipping_partitions_stalled` and
  `increase(vellev_shipping_stalls_total[1h]) > 0` page: a stalled run
  ships nothing more until it is looked into, and the reason is the label.
- **Stopped.** `vellev_shipping_partitions_stopped` are runs this node
  cannot ship for a reason of its own (its store or its settings): the log
  says which.
- **Gone quiet.** `absent(vellev_shipping_lag_seconds)` for 10 minutes on a
  cluster that ships: no node is running the loop, or it is off, or no
  node can read the coordinator.

### Asking what shipping a tenant is doing (DW-668)

The metrics above say how the nodes are doing; this says how one tenant is.
With an admin key:

    vellev backup --node <url> --key <admin key> --tenant acme status
    GET /v1/tenants/acme/backups/status

It is read from the coordinator, so it is the same whichever node answers
and whether or not a node holds the tenant. Asking changes nothing: it
deletes nothing, begins no run, and does not turn shipping on or off.

| `state` | Means | What to do |
| --- | --- | --- |
| `ok` | Shipped, or nothing waits, or what waits has waited under three sweeps (6 seconds at the default `ship_every` of 2). | Nothing. |
| `behind` | A commit has waited three sweeps or more. | A few under write load are normal. If it stays, look at `vellev_shipping_failures_total` and the backup store. |
| `stalled` | The run stopped and `stalled` says why. It never skips a commit, and ships nothing more until it is looked into. | Page. See the reason. After the coordinator's database was restored, see "Starting shipping again after the database was restored"; otherwise do not clear it by restoring over the tenant. |
| `bootstrapping` | Committed, and the run has yet to begin: it begins at a checkpoint, and waits for the tenant to be flushed. | If it stays for an hour, no node holds the tenant: it begins when one does. |
| `paused` | A node of a release before protocol 4 is registered, and the node asked ships nothing while one is; old nodes still running go on shipping. A node that crashed stays registered for up to a day, and a restored database can bring back the rows of nodes long gone. What was shipped stays. | Finish the roll. Where no old node runs, check that none does and wait: its row goes within a day. |
| `off` | The node asked does not ship: shipping is not on, or there is no backup store. | Nothing, unless it is meant to ship. |

`committed` is the position of the tenant's last commit, `shipped` the
position its run has shipped up to and `shipped_at` when that commit was
made. `lag_seconds` is how long the first commit not yet shipped has
waited, 0 if none waits (it is the node's clock against the database's, as
the metric is). `begins` is the position the run starts at: nothing before
it is in this run. `state` is told by the node asked, so `behind` goes by
its `ship_every`.

A stall shows as `stalled` whichever node is asked, one that does not ship
included, and over `paused` and `off`: it is what an operator is to look at.

`shipped` is what has been written to the backup store, not what a restore
can be made from: for that, see the restore section below.

The recovery point is stated under "Restoring from the shipped log" below.

### Restoring from the shipped log (DW-668)

A tenant whose primary store still works is put back to a point of what was
shipped, as a new commit of its own, by `vellev backup restore` with one of:

- `--shipped-position <n>`: the commit at position `n`;
- `--shipped-at <RFC 3339>`: the newest shipped commit at or before the
  moment;
- `--shipped-latest`: the newest position whose history is unbroken.

Over the API it is `POST /v1/tenants/{tenant}/restore` with
`{"shipped": {"position": n}}`, `{"shipped": {"at": "..."}}` or
`{"shipped": "latest"}`, an admin's call like any restore. The answer is
the restore's, with `newest_shipped`: the newest position shipped, which is
above `from.position` where an earlier point was asked for or the history
beyond it is broken. A request made again is answered as it was, without it. The restore
reads each file by the key and sum it was shipped under, and copies it in
under a key of its own; it needs the backup store and refuses without one.

- **A point that was not shipped is a 404** (`restore_point`), and changes
  nothing: one before shipping began at a checkpoint, one after the newest
  shipped, or a moment earlier than the first. So is a missing link or log
  with no log among the nearest 32 links below it: the 404 says "cleared or
  lost". Other damage to what was shipped is not a 404: a missing file
  where one of those links is a log, a checkpoint's frame or file, or a file
  that cannot be read is an error of the node's, in its log.
- **Only the tenant's current incarnation is read.** Shipping begins at a
  checkpoint, so nothing before the first one is a point to restore to.
- **A tenant whose primary files are lost is put back by the same
  call**, from the shipped log or from a backup. Where opening the tenant
  fails for a file that is missing or corrupt, the node opens it as lost:
  it takes the lease, loads nothing, refuses everything but this restore
  (no write, flush, merge or clean), copies the files in from the backup
  store under keys of the restore's own, commits the restore's checkpoint
  after the commit the primary had, and gives the lease back, so that the
  next request opens the tenant as any other. The primary store may be a
  new, empty one. Nothing is needed from the lost cluster but the
  coordinator's database.
  - What the lost store held beyond what was shipped is gone: the commits
    from the last shipped one to the one committed. They are not
    restorable. The answer to a restore **from the shipped log** says
    which: `lost`, with the `first` and `last` position, both included
    (not said where nothing was lost, nor when the request is asked again
    and answered as it was; a restore from a backup does not say it, and
    the link that declares the gap is where to read it then). The restore
    is at the latest shipped position, not the committed one.
  - Shipping starts over at the checkpoint the restore made, and no newer
    one: the commits after it are in the primary and are shipped. The link
    of that checkpoint declares the gap (link version 2, see
    `docs/compatibility.md`): the positions between the last shipped link
    and it were committed and lost. A restore to a position inside it is a
    404 `restore_point` whose reason names them, as is one to a moment
    that falls in it, and nothing is ever restored across it. The shipped
    history before it stays restorable, and so does the checkpoint and
    what follows. The link of version 2 is written only while every node
    registered speaks protocol 3: until a deploy that adds it is done,
    shipping is paused. Finding what lies below a run's first link costs a
    few more reads of the backup store's listing, once, as the run starts:
    never one per batch.
  - If the node stops between the restore's commit and shipping being
    based again, shipping shows as stopped
    (`vellev_shipping_partitions_stalled`) once it meets a commit whose
    file is gone. Ask the same restore again, with the same request id
    (from the shipped log or from a backup): it is answered as it was,
    and a run stopped for a file of a position below the restore's is
    based at the restore's checkpoint. A run stopped for any other reason,
    or not stopped, is left as it is: that stop is to be looked at.
  - One restore of a lost tenant runs at a time; another request for the
    tenant, a read included, is told a restore is running until it ends.
    If the caller of the restore goes away (a client that hung up, a
    timeout), the restore is stopped and the tenant is let go of: ask it
    again, with the same request id.

### The recovery point (DW-668)

If the primary store is lost together with the node, what is lost is the
commits acknowledged since the last one shipped. The kill test
(`killing_the_primary_store_mid_write_loses_only_what_was_not_shipped` in
`crates/vellev-node/tests/node.rs`) writes 23 acknowledged commits at one a
second, ships every fifth, kills the primary store with a write in flight,
and restores into a store of nothing on a node that has none of the old
one's: 20 are kept, and the 3 acknowledged after the last shipped (21 to
23) are lost, none else; the write in flight was never acknowledged and is
not there. Restore is then a commit of its own, and the tenant takes
writes, which are shipped.

So the recovery point is the shipped lag of the tenant when the store was
lost, as `vellev_shipping_lag_seconds` says: a sweep runs every
`ship_every` (2 s by default) and ships each commit once it is made, so the
lag is a sweep and a copy to the backup store, and the alert (30 s by
default, see above) is the bound to hold it to. **What this measures, and
what it does not:** the count is exact, in memory, with a store that does
not delay; the seconds a real backup store adds to a commit were not
measured here. Measure them with the lag metric when shipping is turned on,
and state the recovery point of the cluster from that, not from this.

### The plan of the log clean-up (DW-668, step 1)

`VELLEV_BACKUP_LOG_PLAN_SECS` (off unless set) makes each node work out, for
the tenants it serves, which shipped log links and spilled log frames a
clean-up could delete, and report it. **It deletes nothing, writes nothing
and takes no claim; it is not the clean-up, and there is no setting here that
turns the clean-up on.** Needs shipping and a backup store, and a value of at
least twice `VELLEV_BACKUP_EVERY_SECS`. The plan keeps the larger of it and
the tenant's restore window. One tenant is planned every
`VELLEV_BACKUP_LOG_PLAN_EVERY_SECS` (3600, at least 300), by rotation, its
default partition and current incarnation only, and only while its shipping
is `ok`.

**It reads, so it costs requests to the backup store, and needs Kingsley's
word before it is set on a node that ships in production.** A plan reads the
newest link, about as many links as halving finds the floor in, the floor's
chain and every frame it needs, then every log link below the start once (up
to 8 MiB each; a checkpoint's link is read once for good). Its budget is 256
MiB and 2,000 requests; one cut short goes on at the tenant's next turn, in
memory only, so a restart begins again. Each node plans the tenants it
serves, so N nodes read N times what one would.

The kept backups' records are read apart from that, with a budget of their
own: one listing a turn, and a read of each record that is new, was written
again or could not be used, at most 4,000 reads a turn and 8 at a time (the
plan is one tenant at a time in one task, so that is the node's whole). A
node keeps what it learned of each tenant's records in memory, for up to 16
tenants (about 350 bytes a record, about 1.2 MB for a backup every fifteen
minutes kept thirty-five days), so a steady turn is the listing and a read of
each backup taken since. The first turn after a start reads them all: more
than 4,000 records take several turns, and the plan says
`backup_records_incomplete` and lists nothing until all are read. A list
that is still being filled is never dropped for another tenant's; above 16
tenants the ones that are done are dropped (the one planned longest ago
first), and a tenant that finds all 16 still filling is not kept and reads
its records again at its next turn, until a slot is free. So 16 tenants with
more than 4,000 records each, or whose records keep failing to read, all at
once, can hold the others back: look at `backup_records_incomplete` in the
stops and at `vellev_log_plans_failed_total`.
A list is dropped, filling or not, when its tenant is no longer served by the
node, or has not been planned for two rotations of the tenants planned (a
tenant deleted, or whose shipping is paused or stalled), so that it cannot
hold a slot for ever.

- `vellev_log_plan_candidate_links`, `_candidate_frames`, `_candidate_bytes`:
  what the last plans of the tenants found, added up. They say what a
  clean-up could free, never that anything was.
- `vellev_log_plan_complete_tenants` against `vellev_log_plan_tenants`: how
  many of those looked at every link below their start. A plan that is
  not complete was cut short by its budget, hit the candidate cap (frozen
  until the floor moves, about daily), or found a link listed and gone when
  read (until the next plan, which reads again). The plan does not say which
  of the three it was. The `_candidate_*` figures are meaningful only summed
  over complete tenants: a tenant whose walk is longer than one plan's budget
  shows a part of its candidates, then all of them once, then a part again. A tenant that stays
  incomplete (capped, or still walking) keeps its resume, up to 16 tenants'
  worth, which can keep newer incomplete tenants from resuming: a matter of
  throughput, bounded.
- `vellev_log_plans_stopped_total{reason}`: plans that listed nothing, by
  reason, which carries no tenant, position or key. The log line has them.
  `backup_records_incomplete` means some backup record is not known yet: more
  records than one turn reads, a listing of them that failed (what is kept
  stands, nothing is dropped), or a record listed and gone when read (pruned
  between; it is not `backup_unreadable`). The next turns settle it; if it
  stays, look at the backup store and at how many records there are.
  `vellev_log_plan_last_reads` counts a plan's own requests and not the
  reads of the backup records, which have their own budget.
  `backup_needs` means a kept backup lists a link or spilled frame of the
  shipped timeline by its key in the backup store, or any key under it (no
  record this release writes does). A record lists the logs after its
  checkpoint, and those the checkpoint replays, by their keys in the tenant's
  store; that is its own copy's name, and does not stop a plan, `unreadable` a link that is not one
  of the timeline or a key under `links/` that no link is put under (look
  at it), `no_verified_floor` no checkpoint within reach with its whole
  history, `time_went_back` a link below the floor committed after it, any link: a log,
  a checkpoint or the one a gap is declared after (the database's clock went
  back across a restore).
- The candidates are an upper bound on what a clean-up may delete, not a
  list to act on. The plan assumes, and does not check, that no checkpoint
  above the floor replays from a start below the plan's start (it reads no
  link at or above it). The step that deletes must read those checkpoints,
  take the least start, and stop where it cannot; it does not run without
  that and its tests.
- A walk cut by its budget goes on over the next turns, and a link read in an
  early one may be gone by the last: the plan is as old as its first read. A
  walk that came to its end is thrown away, and the next plan reads again.
  If the tenant's floor moves between turns (a new checkpoint becomes old
  enough), a cut walk starts again, so a tenant with more below its start
  than one plan can read, and a floor that moves faster than the walk, may
  never be complete: look at `vellev_log_plan_complete_tenants` and the
  `budget` stops.
- A checkpoint that replays more logs than half a plan's request budget is
  passed over for an older one, and one that does not fit what is left of the
  plan's budget stops it at `budget`; the bytes of what that checkpoint's
  history then reads are counted after it is read, so a plan can pass its
  byte budget by that much.
- `vellev_log_plans_failed_total`: plans that failed on a read that did not
  answer. The tenant goes on from where it was.
- The plan does not check that the floor's checkpoint files exist
  (`files_checked` is false in the log): the store has no existence check
  cheaper than reading a part. The clean-up, a later step, must settle it.
- Not planned, and said so rather than guessed: a store that lists out of
  order (local disk), the default partition's older incarnations, and
  orphan frames of a shipper that lost a race.
- Not guarded: that a backup pass is running on the node. The plan takes no
  claim, so it can read beside one; it reads only.

## What a backup clean-up deletes (DW-1244)

A file in the backup store goes once no backup record lists it **and** the
tenant's own store has not got it either. A point restore names old files by
the keys they had, so a later backup can list one again and reuse its copy;
a delete sent before then, by a node that had since lost or given up its
claim, could take it. So a pass that has something no record lists lists the
tenant's store first, and deletes no file if that listing fails or ends part
way (the run logs "backed up; pruning failed" and counts
`vellev_backup_failures_total{stage="prune"}`), nor forgets any record.
While it keeps failing, a pass that has such a file prunes nothing at all.
Copies therefore stay for as long as the tenant's store keeps the files, which
is past the restore window and its grace, and go on the first pass after.

A backup also confirms its claim with the coordinator just before it writes
its complete record. One that cannot, the coordinator failing, not answering
or saying another node has the claim, fails and is not recorded.

Three things this does not close:

- **Until every node runs a release with this, an older node can still
  delete a newer node's file.** The same holds for as long as an older
  release runs after a rollback.
- **A node paused between that confirmation and the write.** The record is
  then written whatever happened meanwhile. Harm takes a pause that outlasts
  the pending record (24 hours from when the backup was taken, its copying
  included) and the restore window and its grace, so that another node's
  clean-up has taken a file this backup reuses and the tenant's store has
  deleted it too; a pause before the node's last look at its own clock does
  this only if that clock stopped with it, as a frozen virtual machine's may.
  The looks made just after the record is written may forget such a backup,
  but cannot be relied on: if the node stops, or the coordinator or a store
  fails them, or it has by then found its claim lost, the backup may stay
  recorded and lack the file. This is read from the code, not reproduced.
- **A tenant's store that does not have what it should.** A node pointed at
  an empty or wrong bucket, or a store that has lost the files, lists
  nothing, and every copy no record lists is deleted, as before this release.
  With the store on local disk, a listing can also skip a file whose details
  cannot be read, and a missing folder lists as empty rather than failing.
  Files undeleted in the tenant's store after a pass listed it without them
  can lose a copy to a delete sent before.

Also, a backup can still be left short if the tenant's store has already lost
a segment's `.index` file and nothing else. A point restore still succeeds and
names the file; a backup after it reuses the copy the backup store has, if it
has one, which a delete sent before the restore can still take. With no copy
left, that backup fails instead.

## What a backup pass costs (DW-667)

Measured on made-up data with `crates/vellev-storage/tests/backup_scale.rs`
(an ignored test that prints; the command is in its header), on the store
calls of what a node does for each tenant it backs up: copy and complete,
look again that the files are all there (the mend), and prune. Every tenant
is backed up each `VELLEV_BACKUP_EVERY_SECS` whether or not it changed, one
after another on a node; nodes share the tenants by their claims, so a
pass takes about the sum over the tenants divided by the nodes that run
the loop. The store was in memory (`object_store`'s), with each call made
to take 0, 30 or 100 ms as one to object storage may; 30 ms is a plain
get or put to S3 from the same region, and a listing page took as long
again. Each tenant had `R` backups kept, 15 minutes apart, each listing 30
files, one of them new; 50 tenants for the in-memory run, 2 for the others.

**Calls for one tenant, at `R` kept:** copy and complete are 2 file
listings, 3 puts and 1 delete whatever `R` is; the mend is 1 listing of
the files; prune lists the records, reads those it does not remember, 8 at
a time, and, only when it has something to delete, reads again the records
it always keeps (the newest, and the newest holding data: 1 to 3 gets) and
lists the records a second time, then deletes. Since DW-1244, a pass that
has a file no record lists also lists the tenant's own store, once, whether
or not anything then goes, which for a tenant written to is most passes. The
listing is held in memory whole while the pass goes through it, outside the
memory budget, so this grows with the tenant's files, its log among them: an
estimate, from the sizes of what is held and not measured, is 250 to 400 bytes
a file at the peak, 0.3 to 0.4 GB for a million files, and 250 to 300 bytes
more for each file no record lists. Neither
the time nor the memory is in the figures below: they are measured with a
tenant's store that is empty and not counted. A listing is a call for each
1,000 keys. Which records it remembers (DW-1005, "Reading every record"
above) sets what a pass costs:

- **A node's first turn at a tenant reads every record kept** (`R` + 1
  gets). So does every turn where the backup store's ETags are not the MD5
  of the record, or the tenant does not fit in what a node may keep.
- **A later turn reads only the records it does not know**: one on a single
  node, about one for each node where nodes take turns. The listings still
  grow with `R`.

**The first turn**, and every turn where nothing is remembered (measured
before records were remembered, so without the second listing and the reads
again, which add about 0.2 s at 3,360 and 30 ms):

| `R` kept | what it is | calls (gets) | 0 ms (memory) | 30 ms a call | 100 ms a call |
|---|---|---|---|---|---|
| 96 | 1 day, every backup | 98 | | 0.69 s | |
| 288 | tiered (below) | 290 | | 1.4 s | |
| 1,000 | 10 days, every backup | 1,002 | | 4.3 s | |
| 3,360 | 35 days, every backup (the defaults) | 3,362 | 0.04 s | 13.8 s | 44.7 s |

Seconds are for one tenant. The in-memory time is the node's own work and
is small beside the store's. The model that fits the rows is
`time = delay x (R / 8 + pages + 8)`, with `pages` the listing pages
(4 at 3,360), and it is within 5% of each measured.

**A later turn**, prune alone at 30 ms a call, one tenant:

| `R` kept | gets | nothing to delete | something to delete |
|---|---|---|---|
| 96 | 1 to 2 | 0.09 s | not measured |
| 3,360 | 2 to 3 | 0.29 s (2 listings, 8 pages) | 0.51 s (3 listings, 12 pages) |

The listings are of the records, of the files, and the records again; a node
that has just looked again at the files (the mend) uses that listing.

**How much is remembered.** A node keeps at most 64 MiB, and at most a
sixteenth of its memory budget, over all its tenants. With 30 files listed
by each record and one of them new from each to the next, a tenant takes
about 2.5 MB at 3,360 kept, so **about 25 such tenants fit in 64 MiB**, and
about 80 KB at 96 kept, so about 800. Records that share fewer files take
more. Tenants beyond what fits are read whole every turn, as in the first
table. The limit is on what is kept between passes: while a pass over a
tenant runs, what it knows of all that tenant's records is held, whatever
its size, and is not counted.

**How many tenants a node backs up in a pass** on first turns, or where
nothing is remembered, if it is to take no more
than half of `VELLEV_BACKUP_EVERY_SECS` (the point at which the pass logs a
warning, 450 s of 900), at 30 ms a call: 650 tenants at `R` = 96, 310 at
288, 100 at 1,000 and **32 at 3,360**. At 100 ms a call: 10 at 3,360. The
whole interval is twice those. Nodes that run the loop divide the tenants,
so with three it is three times.

**A 900-second interval needs `VELLEV_BACKUP_TIERS`.** Without them, a node
backs up about 30 tenants a pass inside half the interval (about 65 in the
whole of it); with `86400:0,604800:3600,3024000:86400`, about 300 (about
600 in the whole of it). These are at 30 ms a store call. The store in
these runs was in memory with the delay simulated, so real object storage,
Postgres and production will differ: read the numbers as how the cost
grows, and check `vellev_backup_pass_longest_recent_seconds` once it runs.

What this means for the settings: with every backup kept 35 days and one
made every 15 minutes, a tenant has 3,360 backups, and a node cannot
back up more than about 30 tenants in a pass well inside the interval.
`VELLEV_BACKUP_TIERS` is the lever: `86400:0,604800:3600,3024000:86400`
(every backup for a day, hourly to a week, daily to 35 days) keeps about
270, so about 300 tenants a node on first turns, and thins what is listed
and remembered on every later one, not only what is stored. Watch `vellev_backup_pass_longest_recent_seconds` against the
interval, and see "Alerting on backups".

Not in these numbers: the coordinator's calls for each tenant (a claim, a
look at what is committed, who owns it: about ten, Postgres in production,
here the in-memory one), the copying of files that changed (3 puts at
most here, as one log was new), and tenants whose files are large. A
pass that runs while the node serves requests shares its store connections
with them.

## Clocks

Three clocks matter, and nothing checks that they agree:

- **Postgres's `now()`** dates every commit, and so decides which states a
  restore to a point in the window may go back to and which history is
  forgotten. Every comparison it makes is with times it stamped itself, so
  a constant error in it cancels out.
- **The object store** dates every file as it is written.
- **Each node's clock** decides, at clean-up, how old a file is: a file is
  old once the store's date for it is more than the window and the grace
  behind the node's clock. A restore of a tenant whose files are lost, or one
  without opening that cannot read every commit, also gives out collection ids
  from it: they are not used again only if that node's clock is not behind the
  clock that gave out the last such ids by more than the time between.

What can go wrong, each in one direction only:

- **A**: a node's clock runs ahead of the store's.
- **B**: Postgres's clock steps back after it dated a commit, as on a
  failover to a replica that is behind.

A state a restore may still reach keeps its files while

> **S ≤ grace − (P + W)**, with **S = A + B**

where P is how long a file may sit in the store before its commit is
recorded, and W how long a restore may wait behind a clean-up before it
takes the building lock. P + W is about five minutes at the defaults. So:

- at the default one-hour grace, the clocks may disagree by about 55
  minutes;
- at the least grace a node accepts, fifteen minutes, by about 10 minutes;
- raising the lease or the database timeout raises P, and the floor on the
  grace follows only the store's bound: a long lease with a short grace can
  leave no margin at all.

When S is exceeded, nothing fails at once and nothing signals it. The
tenant's current state is never touched. A restore point quietly loses its
files, and a restore to it fails as missing and commits nothing. A tenant
that cannot be opened at all needs that and a delete given up on top.

S is not checked. That is acceptable only because there is no production
cutover before DW-681, which caps what a clean deletes by the commits
Postgres still holds and removes S. Until then keep the one-hour grace,
keep node clocks on NTP, and watch for clock steps on database failover.

## Rolling deploys and rollback

- **During a rolling deploy** an older node that restores a tenant from a
  backup restores it the old way, by the names the files had, with the old
  hazard: a delete landing late can take a file the restored head names.
  Upgrade every node before asking for a restore, and ask for none while
  the deploy runs.
- **During a rolling deploy** of the DW-1244 release, an older node's backup
  clean-up can still delete a file a newer node's backup has reused (see
  "What a backup clean-up deletes"), and an older node does not confirm its
  claim before recording a backup. Ask for no point restore until every node
  runs this release.
- **Rollback** to a release before DW-680 reads everything this release
  wrote: a restored tenant's files differ only in their names. It brings
  the old hazard back for as long as the older release runs.

### Starting shipping again after the database was restored (DW-1139)

The run shows `stalled` with a reason that begins `T8:` (the backup store is
ahead) or `fork:` (writes passed the old links before a shipper looked).

It begins `break:` where a run came to a position an earlier step left
uncovered: the database was restored once more. Nothing is shipped from there.
Step 1 is for it too: what was shipped past that break may still be there to
take back.

It reads `lost: the link at position N` or `lost: no commit at position N`
where a checkpoint was next after a position the run says is shipped, and that
position is not this database's commit: the database was restored to an
earlier time and written on from there while a shipper noted what it shipped
of the lost history (the first: the database has another commit there), or its
history skipped the position, or its row was forgotten by a node of a release
before DW-1350, which kept rows only from the commit after what a run
shipped (the second). Nothing is linked on it. Step 2 is for it: it tells where
the histories parted from the commit rows, and is refused, as `trimmed`, where
those rows are forgotten already. A node of an earlier release
forgets the row at the last commit a run shipped only when a later commit is
itself older than the restore window (`VELLEV_RESTORE_WINDOW_SECS`, 14 days
by default) and that commit is still the last shipped: the run is behind by
more than a whole window. An idle tenant that is caught up keeps its row. Such
a run, with nothing wrong with it, stalls so at its next checkpoint, and
nothing clears it but this step, which refuses it as `trimmed` when the rows
below are gone too: it cannot be started again, so take ordinary backups and
tell the maintainers. Continuous backup is off by default; while a node of an
earlier release still runs `forget_history` beside nodes of this one, that
state can be made. Asking again is answered `ask again` only where a commit
row appeared at a position a `lost: no commit` stall says has none.

It can also read `the commit at position N names no head of it made on the
commit before`: a shipper caught by the database restore noted as shipped a
position of the lost history, and new writes then passed it. The step
refuses this one: see "If the step is refused".

**Do this promptly, within the restore window** (14 days by default). What
says where the histories parted is forgotten as the window passes. And
while a run is stalled its files and commit rows are kept, so storage
grows.

**For a run that has shipped nothing the window is a hard limit,** whatever
its reason, `T8:` and `break:` among them. Commit rows older than the window
are forgotten below the run's base, and step 2 tells where the histories
parted from those rows. Rows from the base up are kept, so a shipped commit
both histories share at or above the base is still found. If the last one
they share is below the base, step 2 is refused for good once its row is
gone. A run that has shipped keeps rows from the last commit it shipped up
(that row too: a release before DW-1350 kept them from the one after), and
none below, so that a checkpoint is not linked on a link of a history the
database has left; it is then started again only if what it shipped settles
it, or the rows below are kept (see "If the step is refused").

1. **First, take back what you want of the history the database lost.**
   `vellev backup restore --shipped-latest`, while the run is still stalled,
   puts the newest state shipped before the database restore back as a new
   commit. It replaces the current state, writes made since the database
   restore included. After step 2 those links are kept and nothing restores
   them.

   **It is your choice.** If you do not want what was lost, or not at the
   price of those writes, go straight to step 2.

   If you do want it and step 1 is refused, do not go on to step 2 yet:

   - `the latest is not covered yet`: read the end of the refusal.
     `position N can be asked for` names an older state still there: restore
     it first (`--shipped-position N`) if you want it, as step 2 may record a
     break that refuses it for good. `no earlier position can be asked for`
     means there is nothing to take back. Either way, then go on.
   - a refusal that passes: ask again. A `503` usually passes by itself. If it
     says to stop or upgrade a node, or to run `renew-era`, do that first, then
     ask again. For `renew-era`, follow "What to do" under "A database restored
     to an earlier time (DW-997)". Two `409`s pass too, `is being backed up or
     restored from a backup already` and `is being restored already, as another
     request asked`. If the same refusal keeps coming for an hour, tell the
     maintainers, with the refusal;
   - any other: tell the maintainers, with the refusal.

   The restore window above keeps running while you ask again or wait for the
   maintainers.
2. **Straight after step 1,** run `vellev backup --node <url> --key <admin
   key> --tenant <tenant> shipping-restart`
   (`POST /v1/tenants/{tenant}/backups/shipping-restart`). It deletes and
   changes nothing shipped. It answers `shared`, the last position the two
   histories share (0 where they share none), and `base`, where shipping
   starts again. Do not leave a day between the two: rows are forgotten, and
   after step 1 a checkpoint may be what follows the last commit shipped, from
   which the parting cannot be told once that commit's row is gone.
3. **Expect every client of the tenant to fetch everything again:** the step
   commits a restore, so collections' identities change.
4. See `backups status` go back to `ok`. Until the link at `base` is
   shipped, `--shipped-latest` is refused as not covered yet; the end of the
   refusal says which earlier position can be asked for, if any: `shared`, or
   a lower one where an earlier break covers `shared`.

From then on the positions between `shared` and `base` are refused as not
covered. So is a moment after the commit at `shared` and before the first
commit shipped at `base` or past it; until one is shipped, that is every
moment after the commit at `shared`. Where `shared` is 0, it is every moment
before that first commit. `shared` and earlier, and `base` and later,
restore as before, unless an earlier break covers them. If the restored
database's clock was behind, some moments up to the time of the latest lost
commit are refused too, even at or before the commit at `shared`, because
which history they are in cannot be told: the refusal names what can be
restored, and `--shipped-position` is the way to ask then.

A step that failed part way is finished by asking over the API again with
the same `x-vellev-request`, **within a day**: after that the id is forgotten
and asking starts a new step. The command draws a new request id each time,
so running it again does not finish the first step: it starts another,
which may commit another restore. The same id starts another step too where
the run has stalled since, or where something has come past the first one's
commit; where the run is sound it is answered with where the run is based,
if a step based it there, and otherwise refused as not stalled.

**Do not ask again while the tenant is moving between nodes.** A step that
was under way on the node the tenant left can still start the run, and a step
already asked of the node that has it now then starts the run a second time.
What was shipped between their two bases is then refused as not covered,
though nothing is wrong with it and nothing is deleted. Before asking again,
look at `backups status`: a run that is no longer `stalled` needs no other
step.

**A success answer just after a database restore does not prove that backup is
running:** until the stall is noticed, an old request asked again is still
answered with success. Check `backups status` after the tenant's next writes.

#### If the step is refused

These refusals pass:

- the node asked does not ship, or a node of an older release is registered:
  finish the deploy (see `paused` above) and ask again;
- commit rows were trimmed while they were read: ask once more;
- the run was not based at the position named: ask again;
- no run of shipping has begun: it begins when a node holds the tenant and
  flushes it (see `bootstrapping` above);
- the request id was used for another restore: ask under a new one;
- the backup store does not answer: ask again once it does;
- the run is not stalled: just after a database restore the stall may not
  have been noticed yet, so look at `backups status` now, and again after the
  tenant's next writes. If it says `stalled` then, ask again. If `shipped` is
  above `committed`, read it once more: if the second `committed` is still
  below the first `shipped`, backup is not sound though nothing says
  `stalled`, and asking again does not help. Keep taking ordinary backups of
  the tenant and tell the maintainers. Otherwise there is nothing to do.

So does a `503` for the coordinator or a store not answering, another node
holding the tenant, a lost lease, a node stopping or restarting, a copy of
the tenant still in use on the node, the tenant still being opened, or an
opening given up because it got no further: ask again.
A `503` saying `openings given up hold the memory this one needs` means that
work left over from openings the node gave up on leaves no room to open this
tenant there. It can clear as that work ends, or as other tenants' failing
flushes go through; nothing guarantees either. `vellev_opens_abandoned_bytes`
shows what the work holds. If it does not clear, ask another node that serves
the tenant, if there is one. Otherwise check that the store takes uploads, then
restart the node once. If it logs `vellev stopped` and does not exit, kill it.
Do not restart it again and again: once three starts within 24 hours have been
killed, or stopped, part way through replaying the same backlog, the next
replays it with no bound on memory.
A `500` gives no reason in its answer: it is in the node's log. A damaged
link, break or log is answered so.

**These are permanent:** asking again is answered the same.

- the run is stalled for another reason than `T8:`, `fork:`, `break:` or
  `lost:`, the `names no head of it` one among them;
- the link and the commit at a fork, or at a `lost:` position, do not name two
  heads (damage), or a fork stalled at or below a position the run says is
  shipped (a `lost:` stall is not refused for that: what is shipped is what
  is wrong there);
- no link is shipped, or the link at what is shipped is missing or damaged;
- the commit rows needed are trimmed and what was shipped does not settle it:
  nothing is said to be shipped, the commit after it is a checkpoint, or that
  commit's row or log is missing;
- the commit said to be shipped is not of the database's history, or no
  commit row names any link up to it;
- a break record or the log after what is shipped is corrupt.

For these there is no supported way to restart continuous backup of this
tenant yet:

- **Take an ordinary backup now** (`vellev backup ... take`), and see that
  backups are taken as often as the tenant's recovery point needs: scheduled
  ones are every `VELLEV_BACKUP_EVERY_SECS`, a day by default. Continuous
  backup stays off for it.
- **Tell the maintainers,** with the stall's reason and the refusal.
- Do not edit the shipping rows, and delete or change nothing shipped.

**Before shipped history is ever cleared by retention, retention must be
checked against breaks:** nothing is to switch it on until then.

## A tenant that keeps panicking

A node that has panicked on a tenant twice or more, opening it, committing to
it or in its flush or maintenance task, waits before it opens it again: 5
seconds after the second panic, twice as long after each one more, and 5
minutes at most. The count lasts until 30 minutes after the last panic,
through openings that succeed, so a tenant that panics every 20 minutes waits
longer each time. Meanwhile a write there is answered `503`, code
`unavailable`, with `Retry-After`, or sent on if another node has taken the
tenant; reads are answered from a read copy.

`vellev_tenants_waiting_to_reopen` is how many tenants the node waits for now.
The log names them: `a tenant's open panicked`, `a tenant's commit panicked;
the tenant is given up` and `a tenant's task panicked; the tenant is given up`
are errors that carry `tenant`, `panics`, the count, and `wait`, the wait that
count brings (0 after the first). The panic itself is on stderr, just before.

Above 0, find the panic in the log and see whether it began with a release. If
it did, roll back. If it is one tenant's, its data is the suspect. A restore
is let through while the tenant waits, and ends the wait if it succeeds, but
it opens the tenant first. So it helps where a flush, maintenance or a commit
panics: restore the tenant to before the trouble.

Where opening panics, in this order:

1. If it began with a release, roll back. Nothing is lost.
2. Otherwise send the maintainers the panic's message: a release that reads
   the log loses nothing either.
3. Only where the tenant must be back before a fix, restore it without
   opening it (below), knowing what that sets aside.

Tell the maintainers the panic's message whatever the case.

### Restoring without opening the tenant

For a tenant whose log cannot be replayed, on a node with a backup store:

    vellev backup restore --without-opening --shipped-position <n>

or with `--backup <id>`, `--shipped-at` or `--shipped-latest`. Pick a point
**before** the commit at fault: what is restored is loaded, and one that
holds that commit fails as opening did. `--shipped-latest` usually holds it.
Over the API it is `{"without_opening": {"from": {"backup": "..."}}}` or
`{"without_opening": {"from": {"shipped": "latest"}}}` on
`POST /v1/tenants/{tenant}/restore`, an admin's call like any restore.

Everything committed after what is restored is **set aside**: every write
acknowledged since leaves the tenant, sound ones with the one at fault. So
the first try is refused as a conflict that names the positions, and changes
nothing. Ask again with `--accepting <first> <last>` (`"accepting":
{"first": n, "last": m}`). If more has been committed meanwhile, it is
refused again with the new positions. A point from which nothing was
committed since needs no `accepting`.

The answer says `set_aside`, and the node logs `a restore set aside what was
committed`. The restore deletes nothing, and shipping goes on over the
set-aside commits, so once the fault is fixed a restore from the shipped log
to one of those positions brings the writes back (and sets aside what was
written in between). The node's cleaning removes them from the tenant's own
store as it does other history, once it is older than the restore window.

The restore reads the log, to keep collection ids unused again and requests
already answered from being made twice. A commit it cannot read is passed
over, and the answer counts them in `unread`. Their requests are then not
remembered: a client that retries a write answered in one makes it again.

`checkpoint_unreached` in the answer says more may not be kept than `unread`
commits hold: neither a checkpoint nor the tenant's first commit was reached,
so nothing from before what was read is kept. Requests answered there are
forgotten, and collections left out of backups there are no longer noted.
Collection ids are still not used again, provided the clocks agree (see
"Clocks"). The restore's checkpoint then follows none, so cleaning removes
none of the older history until that checkpoint is itself older than the
restore window.

If such a commit is missing and was not yet shipped, shipping stops when it
meets it (`vellev_shipping_partitions_stalled`). Asking the same restore
again, with the same `x-vellev-request`, bases it at the restore's
checkpoint. Only the API can name a request, so where commits may be missing,
restore over the API with that header.

It is not a way past a checkpoint, segment or log of the chosen point that
cannot be loaded from the backup store, nor past a fault in the code that
loads them: the restore then fails before its commit and changes nothing.

The limits: each node keeps its own count, so another may try the tenant once
the lease runs out, and a restart forgets it. An open that ends in a panic is
counted, whether the panic ends its task or comes back to it as an error, as
one off the async threads does, and so is a commit that panics and closes the
writer, a flush's among them; no other failure is. Nor is a panic in what a
flush builds off the async threads before it commits: the flush fails, to be
tried again with backoff and the tenant kept. If a tenant's data makes every
load panic, each read still loads a copy and panics.

## Collection identities, restores and the coordinator's database

Every collection is described (`GET /v1/tenants/{t}/collections` and the
one collection) with an `identity`: opaque, to be compared for equality
only. It changes whenever what the collection holds may have gone back
(a restore of its tenant, or of the coordinator's database), and not with
writes. A copy or a cache kept of a collection is good while its identity
is the same. It is `{era}.{incarnation}.{restores}.{collection id}`: the
coordinator's era, which `vellev coordinator renew-era` changes; the
number the partition was registered as; how many restores it has had,
counted by the coordinator in the very commit that makes each; and the
collection's id, which a restore keeps.

- **No restore while a node of the release before runs.** A node of that
  release makes a restore without counting it, so a collection would go
  back under an identity that says it did not. Nodes of this release
  refuse a restore, answering unavailable (503) and naming the node and
  when it was last heard from, while a node that announced the protocol
  before this release's is heard from within a lease. A node that crashed
  stops blocking restores a lease after it was last heard from, though its
  row stays a day (the asking node's lease sets that window, and a node
  announces every third of its own: keep `VELLEV_LEASE_SECS` the same on
  every node); one rolled back to the release before announces the
  older protocol again, and blocks them again. Such a node's own restore
  cannot be stopped from here: **ask for no restore while a deploy runs**,
  or a rollback, and until every node is on this release.
- **Restoring the coordinator's database from a backup of itself** gives
  back its counters as they were: its restore counts, its incarnations,
  and the cluster id. Identities said before it would be said again for
  content that differs, and so would the generations it gave out. **After
  every restore of the database, and every failover that lost commits,
  follow the five steps, even when no alarm shows (after a failover without
  step 2: see below them):** a node does not notice every restore (see
  below). Restarting the nodes alone drops the copies they hold,
  but the restored database would still give out identities it gave out
  before. `renew-era` changes the era, which every identity starts with, so
  they are new. It does not reset the generations, which may repeat. From
  pull request #329 a lease is matched by its holder as well as its
  generation for that reason; before it, by generation alone. In this order:
  1. stop every node. Keeping one from serving is not enough, on any build:
     a node that has held a lease since before the dump still matches the
     restored row, by holder and by generation, and may go on renewing it;
  2. restore the database (skip this after a failover, or if it is already
     restored);
  3. run `vellev coordinator renew-era --database-url ...` once (the
     era is not the cluster id, which is written into the backups and
     where they lie, and is never changed);
  4. start the nodes. A node that was running through the restore keeps
     the era it had until its next round finds the new one and it exits.
     On a build with the marks (see below), its 10-second round ends it,
     within about 10 seconds, only if it can list the mark store and write
     to the database (a round raises the mark with an update, so a database
     that answers reads and refuses writes leaves the node serving): if it
     cannot, it logs a warning ("could not mark the coordinator's
     database") and keeps serving, with the old era.
     The warning means the node may still be on the old era; no warning does
     not mean it restarted. Check that the process started after
     `renew-era` ran (its start time, or a later "vellev listening" in its
     log), and restart it by hand if not;
  5. revoke again the keys revoked since the dump, first, as they work until
     you do. The audit log says which tenants had a key revoked, but not
     which key: ask whoever revoked it. If that cannot be told, issue the
     tenant a new key, have its clients moved to it, and revoke all its older
     ones. Keys issued since the dump are gone: issue new ones to the clients
     that used them. Then open every tenant: one removed since the dump may not open
     (see below). Do step 4 of "What to do" below. Last, remove again the
     tenants removed since the dump. **Removing a tenant deletes every file in
     the store under its name**, so remove one again only when both of these
     hold. First, the audit log (the README's "Audit log") shows it was
     removed after the dump, when and by whom: `DELETE` on
     `/v1/tenants/{tenant}` with the outcome `ok`. Second, its owner confirms
     that it should still be removed and that no tenant of that name was made after that. The log
     cannot confirm this alone: each event is only in the log of the node that
     received the request, so read the logs of every node that ran since the
     dump, those since replaced and the runs before this restart included,
     and take finding nothing as no proof. A tenant is made by `PUT` on the
     same route, or by `POST` on `/v1/tenants/{tenant}/restore`: if there is
     such a line after the removal, whatever its outcome, do not remove the
     tenant. The newer tenant's files are under the same name, and would go
     too. If either of the two conditions is not met, leave the tenant.

  After a failover, or if the database is already restored, do not restore
  it again: stop every node, skip step 2, then do steps 3 to 5.

  A node notices most restores that skip step 3 only from the release that
  has the marks: see below. Before it, `renew-era` is the only protection.

  **The store is ahead of a restored database.** The tenants' files are in
  the store, which the restore of the database does not touch. A tenant
  comes back as the database says it was at the dump: what was written
  after it is lost, an update after it is reverted, a delete after it is
  undone, and the files those writes made stay in the store. Two cases may
  not open, for missing files: a tenant removed after the dump (its files
  are purged from 10 minutes after the removal by default, and its files and
  backups from 15 where there is a backup store), and
  any tenant if the dump is older than its restore window and the grace.
  Open every tenant before saying it is back. Keys revoked after the dump
  work again: revoke them again.

  By the code (`Writer::clean` in `crates/vellev-storage/src/partition.rs`;
  not tried in the drill), ordinary clean-up deletes those files only once
  they, and a checkpoint of the tenant's new history past their positions,
  are older than the restore window plus the grace (by default 14 days and
  1 hour). Continuous backup may hold them longer, and a stalled run holds
  them for as long as it is stalled. The files of a tenant made
  after the dump are not cleaned: the database has no row for it. Write down
  what the database was at the dump, and tell the tenants what was lost.

  **Leases after a restore.** The rows of `vellev.partitions` come back with
  the lease holder and expiry they had at the dump. By the code (`acquire` in
  `crates/vellev-storage/src/coordinator/postgres.rs`), a node takes a
  tenant's lease at once if the row has no expiry, or one that is not after
  now by the restored database's own clock; otherwise it is refused, told
  which holder the row names, until then. A node's id is new at every start,
  so a restarted node waits like any other, even with the same host and URL.
  A dump older than the lease (`VELLEV_LEASE_SECS`, 30 seconds by default)
  makes no node wait, unless the restored database's clock is behind the old
  one's. In a drill whose leases had long expired, the node took both
  tenants with no wait. A lease still current at the restored database's
  clock was not tried.

  The generations come back too. That a lease taken afterwards may be given
  a generation the lost history already used comes from reading the code,
  not from the drill: a generation is taken from a sequence the restore puts
  back (`nextval('vellev.generations')` in `acquire`). A tenant-store file's
  name carries the writer as well as the generation (`Layout::named` in
  `crates/vellev-storage/src/blobs.rs`), and a writer's id is new each time
  a tenant is opened for writing, so those files do not meet. Continuous
  backup links are named by position alone
  (`crates/vellev-storage/src/link.rs`) and can meet: none is overwritten,
  but that tenant's continuous backup stalls (step 4 of "What to do" below).

## A database restored to an earlier time (DW-997)

**Which build.** Noticing a restore by the mark came with DW-997 in two
pull requests: #329 added the `mark` column (migration 0014) and the lease
fence by holder, and #339 made nodes raise and check marks. The column
stays after a rollback, so it does not show that a node is protected. Look
for `vellev_database_mark_age_seconds` in a running node's metrics. It shows
that the node's build checks marks, and a value that stays under 60 shows that
they are being put. Its absence proves nothing by itself: metrics are served
only where `VELLEV_METRICS_LISTEN` is set, and not this one until the node
has connected to its database. Without it, take the commit from
`vellev commit`, or from `commit` in the "vellev listening" log line, and
check that #339's merge is in it: `git merge-base --is-ancestor a50118af
<commit> && echo protected`. Take the node as protected only if that prints
`protected`; if it prints nothing or an error, or the commit is `unknown` or
not given, take it as not protected. The version number does not tell builds
apart (both are 0.2.0). The image tagged
`sha-3fdd13b630d49091b7ad1e4bc0e8bc38c9ac0eca` has neither pull request
(checked with `git merge-base --is-ancestor`), and a drill on it noticed
nothing. On a build without #339, everything below about the mark does not
happen, and **`renew-era` after every restore is the only protection**:
nothing detects a skipped one, and a node left running may keep the old era
for any tenant it has open: restart every node (from the code; no drill
tried it).

The coordinator keeps a counter, the mark. Every node raises it every 10
seconds and then puts an empty object named for the value in the primary
store, under `_database-mark/{cluster id}/`. A database whose mark is below
the greatest in the store is behind: it was restored to an earlier time, or
lost commits in a failover. A node looks when it starts, every 10 seconds,
before it takes a tenant up, and before it deletes a removed tenant's files
or prunes backups.

**The limit: a restore to a point after the greatest mark put in the store
is not noticed.** That is about the last 10 seconds of a running cluster
while the puts succeed, and **as long as they have been failing if they do
not**, with no other bound. Writes acknowledged in that gap are lost with
identities unchanged. Alert on the mark's age (below). Nor is it noticed
when the store is rewound with the database (a snapshot of one machine
holding both, or both restored to one time) or swapped for an empty one, or
when the restore is to a point when only nodes of an older release ran.
After any of those, follow the steps above by hand (skipping the restore if
the database is already restored).

On a local directory shared by many nodes one look can also miss it (see
"The store" below).

**What you see.** `/health/live` is 200, `/health/ready` and every API call
503 `unavailable`, saying the coordinator's database is behind the store. A
node that was running exits first, with no drain and no handover, and its
replacement says this. Alert on `vellev_database_behind` above 0 and on
`vellev_database_mark_age_seconds` above 60.

**What to do.**

1. Confirm the database was restored or failed over, and that this is the
   one to keep. Restoring again, to a later point, may clear the alarm, but
   the steps above are still needed, in their order. After a failover, never
   restore over the promoted database.
2. Stop every node that is still running, then run
   `vellev coordinator renew-era`, from this release's binary or a later
   one, and start the nodes. Nodes waiting at their start pass at their next
   try. For a node that could not be stopped: a node still running exits on
   seeing the new era, releasing its leases, and is to be started again. Its
   10-second round ends it only if it can list the mark store and write to
   the database: if it cannot, it warns ("could not mark the coordinator's
   database") and keeps serving, and may still be on the old era; no warning
   does not mean it restarted. Check that the process started after
   `renew-era` ran (its start time, or a later "vellev listening" in its
   log), and restart it by hand if not.
3. Check what the restore took back: writes after its point, tenants made or
   removed since, keys revoked since (revoke them again).
4. With continuous backup on, take an ordinary backup of every tenant now,
   whatever its status says. Then read each tenant's status before its first
   new write, if you can. The status reads `committed` first and `shipped`
   just after, so a busy tenant can show `shipped` above `committed` for a
   moment: read it again. If the second `committed` is still below the first
   `shipped`, backup is not sound, even if the status is `ok`: keep taking
   ordinary backups of that tenant and tell the maintainers. Restarting a
   node does not bring the fault out: nothing is checked while `shipped` is
   above `committed`. Once new writes have passed `shipped`, the run may
   stall, or may go on and show `ok` though it is not sound, so a later `ok`
   does not clear it. Any other tenant whose shipped links reach past its
   restored position will stall, but it may show `ok` until its first new
   write, and for a while after it: the stall is noticed at a later sweep.
   Read its status just after that write, note `committed`, and look a minute
   after the write: backup is sound only if the status is `ok`, `shipped` has
   reached that `committed`, and `shipped` is not above `committed` when read
   twice as above. Watch `vellev_shipping_partitions_stalled` too.
   `renew-era` does not change a stall: see "Starting shipping again after
   the database was restored". For a tenant that stalls, keep taking ordinary
   backups until shipping has been started again and, after a new write, its
   status passes the same check. Do not edit the shipping rows by hand.

A node that kept a copy of a tenant for reads from before the restore lets
that copy go when the database says the tenant is behind it, at most once a
minute for each tenant, and warns ("a copy for reads was ahead of the
committed state"); `vellev_read_copy_reopened_total` counts these. That is a
safety net for the reads, not a replacement for the steps above: it does not
touch what a restore took back from the writes, the era, or shipping. A read
refused with a 503 in that minute is to be sent again.

**Do not roll back to get rid of the alarm.** The release before serves a
restored database without a word. If an orchestrator would roll back a
deploy that never turns ready, hold the rollback and follow "What to do"
above. A wrong alarm, however it came (an idle cluster whose failover lost
only the mark's own update raises one), costs one `renew-era` and a restart
of every node. There is no setting to serve a database that is behind.

A `renew-era` run for no reason restarts every node that can list the
store and write to the database, within about 10 seconds: requests in
flight fail and every tenant is opened again.

**A database clock that was fast** at an earlier `renew-era` leaves marks
far ahead, and after a restore to before that renewal no `renew-era` passes
them until real time does. With every node stopped, delete the objects
under `_database-mark/{cluster id}/`, then run `renew-era`. A database
backup taken between the bad renewal and that cleanup still holds the
far-ahead marks: after the cleanup, any restore to a point before it needs,
with the nodes stopped, `UPDATE vellev.cluster SET mark = 0` and then
`renew-era`.

**The store.** A node needs to list, put and delete under `_database-mark/`.
Where deletes are refused or fail, the names pile up and the listing slows,
until openings are refused: the log says each mark not deleted.
A round deletes only what it can list, so a backlog too large to list in
5 seconds does not clear itself once deletes work again: delete the objects
under `_database-mark/{cluster id}/` by hand, **keeping the greatest name**.
Do not do it with a rule that expires them by age, which removes the greatest
too once no node has put one for that long.
The store's listing must show every finished put (S3 and a local directory
do), and the database read must be the primary, never a replica. On S3 this
is 8,640 listings and 8,640 puts a day for each node. On a versioned bucket,
set **both** lifecycle rules under `_database-mark/`: expire noncurrent
versions, and remove expired delete markers. Without them the listing, which
every opening of a tenant waits on, slows over weeks until openings are
refused.

**A local directory as the store is not for more than about 8 nodes; with
more, use an `s3://` store.** A listing of a local directory reads names
before it reads each file, and passes over a file deleted in between. Nodes
put and delete marks all the time, so a slow enough listing can miss recent
marks, or all of them, and one look at a database put back to an earlier time
could then find it sound (DW-1264). A look is what lets a node take a tenant
up, delete a removed tenant's files and prune backups, and a delete is not
undone. Stopping every node before a restore, as the steps above say, leaves
nothing deleting marks while it is restored: what is exposed is a failover that
loses commits, or a restore with nodes left running. The 8 is a margin chosen
from reading the code, not a measured limit. S3 is not affected.

**A restore drill** whose store is a copy of the live one may find the
copy's marks past the dump's: it is behind until the `renew-era` the drill
runs anyway. Two databases cloned from one must not share a store.

## A drill for the coordinator's database

The restore drill above brings a tenant back from a backup. This one tries
the restore of the coordinator's own database, on a copy of the cluster
with a database and a store of its own, never the live ones.
**Start its nodes with `VELLEV_BACKUP_STORE` unset, or naming a copy, never
the live backup store:** the restored database has the live cluster's id, so
a drill node would write, prune and purge the live cluster's backups as its
own.

1. Write down, for each tenant, its count of objects, a few ids and titles,
   and a search with its answers, and the database's rows of
   `vellev.partitions` (generation, log position) and `vellev.cluster`
   (its era). Write nothing between this and the dump.
2. Dump the database as the nightly backup does:
   `pg_dump -h <copy's host> -U vellev -d vellev -Fc -f vellev.dump`, then
   `pg_restore --list vellev.dump`. Then write more, in every tenant: new
   objects, an update, a delete.
3. Stop every node of the drill, and none of the live cluster. Copy the
   store whole, after those writes: the copy is ahead of the dump, as in a
   real restore.
4. Check first that the host is the drill's: `--clean` drops what is there.
   In a fresh, empty database restore the dump:
   `pg_restore -h <drill host> -U vellev -d vellev --clean --if-exists
   --no-owner vellev.dump`. It must exit 0.
5. Check that the URL is the drill database's, and always give it: without
   the flag the command uses `VELLEV_DATABASE_URL`, which may be the live
   one. Run `vellev coordinator renew-era --database-url <drill database>`:
   it prints
   `the coordinator's era is now <era>`. Write that down.
6. Start a node on the copy of the store and the restored database.
7. Check: `/health/ready` is 200 and every tenant opens; each count, the
   ids and titles and the searches are those of step 1 (the dump's
   moment); exactly the later writes are lost, the update is reverted and
   the delete is undone; the collections' identity starts with the new
   era; a write to each tenant lands and is counted.
8. Throw the drill's containers and copies away.

A drill on made-up data (two tenants, 60 and 40 objects), on a build
without the marks, with a mock S3 store and no backup store, lost exactly
the later writes. It did not try skipping `renew-era`, a node left running,
or a lease still current; with real sizes, time it from step 3 to step 7.

## A tenant already broken by a late delete

A tenant restored before DW-680, whose restored head named a file a delete
given up then took, cannot be opened: every node fails to load it, naming
the missing file. It cannot be restored in place either, as a restore
opens the tenant first. By hand: once no delete can still be in flight
(the tenant's backup claim and every node's lease have long run out), copy
the missing file from the backup the tenant was restored from,
`_backups/{tenant}/data/{lineage}/{cluster}/{key}`, back into the tenant's
store under `{key}`. Then open the tenant and take a backup. DW-668's
`open_lost` is to make this a restore.
