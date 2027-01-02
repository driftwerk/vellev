# Release notes

What each release of the published crates, `vellev-core`, `vellev-index`,
`vellev-api` and `vellev-client`, changes for whoever uses them, and what a
node of that release answers differently. The breaking changes are those
`cargo semver-checks` finds against the release before, and whatever it
cannot see.

## What stops a release

A release is checked by every gate a commit to main is, and by two more.

The benchmark's hard gate is run on the commit released, on 100,000 rows
and on 1,000,000. If it fails, is cancelled or times out, no crate is
published and no image is named by the version, though a tag's push still
pushes the image `sha-<commit>`, which does not wait for the benchmark. A
run of Publish by hand tests the branch or tag it was started from, which
need not be a tagged commit. If the cause lay outside the commit, as an
error from Docker Hub does, use "Re-run failed jobs". If the benchmark
really failed, fix it and tag the commit that does; if any crate is already
published at that version, bump the version too.

No dependency may have an advisory in the RustSec database that
`deny.toml` does not ignore. No per-commit gate is held to that, so that
an advisory reported overnight does not turn unrelated work red; the
nightly checks it instead, and opens an issue while it fails. An
advisory reported the morning of a release therefore stops it, until the
dependency is moved off or the advisory is ignored in `deny.toml` with
its reason, a date to look at it again, and the owner's OK.

The check reads `deny.toml` as the tagged commit has it, so running a
release an advisory stopped again changes nothing: tag the commit that
carries the fix, a new version or the same one moved to it. Running Publish
by hand from main instead publishes the crates but does not name the image.

## 0.2.0

New counters: `vellev_merge_rows_written_total`, the rows of the segments
merges committed, and `vellev_merge_rows_lost_total`, the rows of segments
merges built and then did not commit, or whose commit was not known to have
landed. A build that ended before its segment was whole is not counted.

A backup asked for under a request name (`x-vellev-request`) is made once: the
name is kept in the backup's record, and asked for again within a day it
is answered with that backup, and nothing is copied. Asked for while the first
is being made it is answered `503` with `Retry-After: 5`, to be asked again
under the same name, where an unnamed ask is still a `409`; the same name
with other settings is refused (422). `Tenant::back_up` and
`back_up_choosing` of the client now name every backup, so a backup asked for
while another is made, or tried again after its answer was lost, no longer
fails at once with a conflict or makes a second one: the call waits for the
first, for up to `Options::backup_wait` (an hour by default; it does not use up
the request's tries), and is answered with the backup it made. This reaches
`vellev backup take`, which waits without printing. A name asked for lists the
tenant's backup records and reads those of the last day. New: `Tenant::back_up_as` and `back_up_choosing_as`,
which take the caller's own name, to be kept across calls or a restart, and
`Options::backup_wait`. A node of the release before ignores the name, so during
a rolling deploy a repeat that lands on one makes another backup. The record
gains a field, `request`, that the release before ignores. See
`docs/runbook.md`.

A node that has panicked on a tenant twice or more lately, opening it,
committing to it or in its flush or maintenance task, waits before it opens it
again, from 5 seconds up to 5 minutes. A write, or starting shipping again, is
answered 503 with `Retry-After` meanwhile; reads are answered from a read
copy. A restore is let through and ends the wait if it succeeds, but it opens
the tenant first, so it does not help where opening is what panics: there, a
restore from the backup store can be asked for without opening it (`vellev
backup restore --without-opening`, or `without_opening` in `vellev-api`'s
`RestoreTo`), which sets aside what was committed since and is refused until
the request names those positions. Before, a tenant was opened again for the
next request, however often it had panicked.
The wait is each node's own and is lost at a restart. A panic that comes back
as an error is counted where it ends an open or a commit, and not where it
fails a flush's build. `vellev_tenants_waiting_to_reopen` is new. See
`docs/runbook.md`.

`vellev_cgroup_memory_stat_bytes` has a third `kind`, `file_dirty`: the
file-backed memory still to be written to disk. It is part of `file`, so a
sum over every kind counts it twice.

`vellev_tenants_unsettled` now counts every tenant with a merge due, so it
can stay above 0 for an hour or more after a node restarts, and for as long
as there is no room for a merge.

A restore from the shipped history to a moment is now refused where the
commit it falls on, or may fall on, is missing from the backup, except as
the limits below say (DW-668). Before, an older state could be restored without a word. A restore to a
position that rests on a missing log was refused before too, as missing or
damaged, and is now told the same way.

What the refusal says depends on what is gone. A checkpoint's frame or file
that is gone is always told as lost. For a missing link or log: if one of
the nearest 32 links below it is a log, the file was lost, and the store's
error names it. If not, the history may have been cleared or lost, and the
refusal says so. Nothing in vellev clears old logs yet, so today this means
they were lost, unless something outside vellev removed them. Through the API and the command line these come out
differently: "cleared or lost" is a 404 with that reason in its message,
but a lost link, log or checkpoint file is a 500 with a general message
("the node failed to serve the request"), and the key is only in the node's
log. A moment that used to be answered with an older state, status 200, can
now be either.

A position whose own link is gone is still refused as before, with "no link
of position N was shipped", as "committed and lost" where a later link
declares a gap over it, and as "not covered" inside a break, not with the
above.

A position can be in the backup and still be refused, if what it rests on is
not: ask for the latest, or for a later position where its checkpoint, what
that replays, and every log up to the position are there. A later position
can be refused too, where its checkpoint replays a missing log, or if it
rests on the checkpoint made when the tenant was put back after a loss, and
the last log shipped before the loss is now missing, or the restore would
need the lost commits.

Limits:
- If the newest link is lost or was never shipped, a moment at or after its
  commit is still answered with the commit before it, without a word: there
  is no link above to say what came before.
- A missing commit with the very same time as the link below it can't be
  seen, and a moment at exactly that time is answered with the link below.
- A log more than 32 links below what is missing isn't found, and the hole is
  told as cleared or lost.
- Times are not compared across a break (where shipping started again after
  the database was restored to an earlier time), as before. A moment that
  cannot be told to be in the shared history or in the new one is refused.
  Commits the restored database made before shipping started again have no
  link, so a moment between such a commit and the new base can still be given
  the shared history. A moment before the oldest link may be refused without
  a position named, and a base link that cannot be read fails a restore by
  moment from before the break.
- A moment exactly at a commit that is there is answered with that commit if
  everything its restore rests on is there. If something is missing, it is
  refused as above: "cleared or lost" (404), or lost, with the store's own
  error (500). It also fails with the store's own error where a link or
  checkpoint file it needs cannot be read.

When a node that is stopping refuses a write sent on to it, the node that
sent it on waits up to 10 seconds for the tenant to be let go, then sends
the write to whoever holds the tenant or takes the tenant up (DW-1267). A
restore is refused as before. A client that gives a request less than about
15 seconds can now time out where it was told to try again: give it more than
15 to have the refusal, which mostly comes by 10, and 30, the default of
vellev's own client, to have the write made after a wait.
`vellev_hand_over_waits_total` counts these waits, and
`vellev_hand_over_waiting_bytes` is what waits now.

While the store fails to take a tenant's log or checkpoint file, the node
tries again before it gives the tenant's writer up. It starts no new try
later than 15 seconds after the first, or half the lease if that is shorter
(DW-1170). A try already under way is waited for until its upload ends or
times out; a large file goes up in parts, so that can take longer than one
request to the store. A write can therefore take longer where before it
failed at once: usually up to about 20 seconds. If the store stops
answering, a write could already take minutes, and can now take up to about
15 seconds more. A client that times out first does not know whether the
write was made. A refusal for permission is not tried again.

A node notices that the coordinator's database was restored to an earlier
time, or lost commits, and serves nothing from it until `vellev coordinator
renew-era` is run (DW-997). A restore to about the last 10 seconds before it
is not noticed, and longer if the node's marks could not be put meanwhile.
Migration `0014_database_mark.sql` adds a column. A node now needs the store
to answer a listing before it starts. See `docs/runbook.md` and
`docs/compatibility.md`.

A node that kept a copy of a tenant for reads from before such a restore no
longer answers a read that asks for the latest state, or for a position past
what the copy has, from that copy once the database says the tenant is behind
it (DW-1190). Before,
the copy was taken for out of date and answered from, so a client could read
rows the restore took back, with `renew-era` run or not. The copy is now let go
and opened again from what the database says, and the read gets the restored
rows. It is let go for this at most once a minute for each tenant. A read that
finds the copy ahead again within that minute is answered with a 503 (`this
node has not caught up with tenant ... as far as asked`), and is to be sent
again; reads that ask for no more than the node has are answered as before, and
are corrected within `follow_every`, a second by default, as the node follows
the tenant, or, if a copy of that tenant was already let go in the last
minute, once that minute is over. Each copy let go is logged as a warning, and
`vellev_read_copy_reopened_total` counts them. This is a safety net. The steps
in `docs/runbook.md` after a restore are still all of them.

A write that changes nothing and names no request, one refused as it is
committed for what the tenant holds among them, is now checked with the
coordinator before it is answered (DW-1261). So it fails with 503 while
Postgres cannot be reached, where a node still holding the tenant answered
it before, and a tenant that has been removed is answered 404. Each group
of such writes that commits nothing costs one read of the partition's row,
asked again if it fails; the cost is not measured. Some refusals for good
that a node makes before the commit, as of a write too large for the tenant
or a model the node does not run, are now checked the same way, at the cost
of one read each: they too answer 503 while Postgres cannot be reached. A
refusal that says to try again later, as for a backlog, is not checked.

Bring clients up to this release before the nodes: see
`model_unavailable` below.

A node with a bound on unflushed rows that opens a tenant with much log to
replay builds segments as it goes, rather than holding it all unflushed. A
lot is a quarter of the unflushed bound, so at the default bound 1/32 of
the node's memory limit: 64 MiB, decoded, on a node of 2 GiB, and 128 MiB
on one of 4. A segment is stored once what is replayed comes to a lot with
more log still to apply, and such an open needs uploads: while the store
refuses them, writes to the tenant are unavailable until they work again,
and reads are answered from a read copy, which holds the whole backlog in
memory (DW-1214), except while a try at the open is under way: see below.
Each try lets the copy go and the next read loads it again.
Nothing is lost. A tenant with less waiting, or past that only by the last
few logs applied together (up to 16), stores nothing as it opens, and
opens as before. No size is a clean limit on memory. On 2 GiB nodes
running the code before this change, with a write as the first request
after each restart: 62 MiB waiting, no kill seen in 9 restarts (peak up to
1,504 MiB); 95 MiB, one of 9 restarts killed, at 1,988 MiB; 125 MiB in 16
small writes, 9 of 9 up (peak up to 1,536 MiB), while one write of 125 MiB
was killed three times. A read alone, or a read followed by a write, can
still get such a node killed (DW-1214). A start can also be killed near the final commit
and come up on the next one: seen once, at 1,908 MiB, with the cause
suspected and not measured. One write large enough is never split, and can
kill the node on every restart.

While a node loads a tenant it opens to write to it, it keeps no copy of
that tenant for reads, so that the unflushed rows are not in memory twice.
An open given up as stalled can still hold memory for a while, beside a copy
loaded after it.
Reads of the tenant on that node wait for the writer; before, a copy
opened earlier answered them. A read that has waited 25 s gets `503
unavailable` with `Retry-After: 15`, which the Rust client waits and
retries; a caller with no retries, or with a time limit under 25 s, gets
an error where it used to get an answer. The open first waits for
requests still using the copy, and for a copy still being loaded: after
15 s it gives up, having replayed nothing, and the write gets a 503 to be
sent again (`vellev_opens_given_up_for_a_copy_total` counts these). It
does not wait for a small copy that is up to date, one under 1/64 of the
node's memory limit at the default unflushed bound, or under 32 MiB on a
node with no bound. A text search holds no copy while its text is
embedded. Before all that, while the open sizes what there is to replay and
waits its turn, the node opens no new copy of the tenant: one already open
goes on answering, and a read of a tenant with none waits for the writer,
for the same 25 s a try. That wait for the copy comes once the open has
its place among the node's opens, so one slow copy keeps that place, and
the memory set aside for the open, for up to 15 s a try: the single place
where more than 16 MiB waits to be replayed, one of four otherwise. After
giving up, new reads of the tenant on the
node are held off for 15 s more, and take no copy, so that the next try
finds it free once the reads already running end. A read held off waits 25
s at most and then gets `503 unavailable` with `Retry-After: 15`, also
where reads are held off longer: the Rust client retries it, and a caller
with no retries gets the error. Tries that keep giving up hold reads off
for 60 s at most from the first; for the next 30 s a try that finds the
copy in use looks for it for 200 ms and gives up with what is left of the
30 s as its `Retry-After`, and one that comes within 1 s of such a look is
refused at once, with `Retry-After: 5`, and holds no read off. A read that
runs longer than the write's tries last still has the write fail, with
nothing written, until it ends. Once the 30 s are over, tries that keep
giving up can hold reads off for another 60 s. A read that waits twice, as
a text search can, may be counted twice in
`vellev_reads_waited_for_writer_total`.

On a node with a bound on unflushed rows a read copy now loads in parts,
keeping no log it has applied, so that a long backlog is not held twice as
it loads. The first pass over a backlog keeps at most about a quarter of the
bound; a backlog larger than that may be read twice in full, the second time
from the disk cache where it has room. A writer also waits for what a failed
load of a copy still holds, however small: the exemption for a small copy
does not apply to it. A read or write of the disk cache still under way as
the load fails is not waited for, and can hold that file's bytes until the
disk answers.

Reads of a tenant that are waiting on the load of its read copy, when that
load fails in storage, now all get its error, where before the next in line
loaded again. A fault of the object store, or of the coordinator as the load
asks it, or a local disk that does not answer, answers every one of them
`503 unavailable` with no `Retry-After`,
which the Rust client retries. Other faults, such as a file that is missing
or corrupt, answer every one of them `500`, which it does not retry. A read
asking afterwards loads afresh. A write can get such an error too, from a
load already under way: on a node that has met a model it cannot run, a
write that may need a vector made, to a tenant no node holds, reads the
tenant first.

A node that is killed while it builds those lots leaves what it stored, which
is deleted only after a later commit. So that a node killed again and again
does not go on adding to it, lots are switched off for a tenant once three
starts within a day, on nodes with at least as much memory, have had their node
killed, or stopped, while building them or committing what they built. A start
that fails with its node still running does not count, unless the store also
refuses to delete its note; if it fails at or after the final upload its files
stay until a later commit. The next starts replay the whole backlog into
memory, as before this change, and so hold as much memory as the backlog takes,
with no bound. That is logged as a warning naming the tenant, and counted in
`vellev_replays_without_lots_total`; a node killed soon after may not have been
scraped, so the warning is the reliable sign. If such a node opens the tenant
and stays up, there is nothing to do: lots are tried again after the tenant's
next commit. If it is killed, start it with more memory. Waiting a day has lots
tried again, and does not help a node too small to finish.

A node now refuses writes it used to take. One write holding more than a
sixteenth of the node's memory is refused with 413 `too_large`, and one that
would take a tenant's data past its share of the node with 507
`over_capacity`, a new code that a client of 0.1 reads as unknown. A write
refused with 413 can be sent as smaller batches. That does not help a tenant
refused with 507, which is over its share: delete rows, or use a node with more
memory. The cap on one write, 128 MiB on a node of 2 GiB, is not shown to be
safe: a write under it may still get a node killed as it restarts.

A tenant's share is `VELLEV_TENANT_MEMORY_PERCENT` of the cgroup's
`memory.max`, 25 unless set; 0 turns it off. **A tenant already over its share
when the node is upgraded is refused writes that add to it from then on**:
delete rows, raise the share, or give the node more memory. A write that only
changes rows there are, taking no more between them than they did, is taken a
twelfth past it. A tenant further past than that is refused every write that
adds anything, one that makes a row smaller among them, as the old row stays
until a merge leaves it out: delete rows first. Deletes, and writes that change
nothing, are not refused for the share. New counters: `vellev_writes_over_capacity_total`,
`vellev_writes_held_for_own_writes_total`,
`vellev_writes_held_for_dead_rows_total`,
`vellev_writes_held_at_memory_line_total` (those of the writes held for memory
that were refused at the whole node's line),
`vellev_writes_held_for_vectors_total`,
`vellev_writes_held_for_unflushable_total` and
`vellev_writes_never_fitting_total`.

**The share limits one tenant's size. It is not a promise that a node can
always be restarted.** It was measured with one tenant, of one layout of
segments, on a node of 2 GiB. Two large tenants opening together are not
measured, and that the same percentage holds on a larger node is assumed. A
tenant already over its share is not helped by it: in our measurement a node
of 2 GiB was killed while opening one holding 904 MiB, with nothing waiting to
be saved, on 6 of 6 first starts. No rows were lost, and a node of 8 GiB
opened a tenant of 1,094 MiB.
Earlier releases have no limit on how much one tenant holds in total.

**Nor does the share count a read copy of the tenant.** A node opening a tenant
to write to it lets go of that copy first, so that the two are not in memory
together, unless the copy is small and up to date, as described above. An open
given up as stalled can still hold memory for a while
(`vellev_opens_abandoned_bytes`).

A node no longer opens every tenant with a backlog of log at once. It first
sizes what each has to replay, four tenants at a time. A tenant with nothing
to replay then opens as before, waiting for no other tenant's open. It can
wait for the sizing: should the store stop answering for the logs of four
tenants being sized, no other tenant with anything written is opened until
the requests of one time out, which takes some minutes at the default
settings. At most
four with up to 16 MiB (or a lot, if less) open at once. The rest open one at
a time, in turn, and with
a bound on unflushed rows only once a lot fits under it; writes are refused
with 429 where they would take that room. A request for a tenant still
opening after 25 seconds, a read with no read copy among them, is answered
503 with a `retry-after`, while the open goes on. An open that gets no
further, for about eleven minutes at the default settings, is given up and
tried again when next asked for. Should work of it that cannot be stopped
leave no room, tenants with a backlog are refused until it ends; see
`vellev_opens_abandoned_bytes`.

Taking turns does not make sure that a node is not killed as it opens: small
opens do not limit what is loaded, and neither do tenants already open.

The workspace's version is 0.2.0 from the change that added what follows
on restores, deletes and reads. Upgrade every node before asking for a
restore or sending a delete with a `limit`: see `docs/compatibility.md`.
Migration `0009_restores.sql` adds the table restores are recorded in, and
`0010_lineage.sql` gives the cluster an id and each tenant a lineage; both
are applied as a node of this release starts, and a node of the release
before runs on the migrated database. Postgres 13 or newer is needed for
`0010`. While both releases run, remove no tenant and ask for no restore
from a backup; backups go on, each release keeping its own where the other
never looks, so that a tenant backed up by both has two sets until the
window ends, and nothing either release keeps is pruned by the other: see
`docs/compatibility.md`.

Before you upgrade, look at `VELLEV_GRACE_SECS`: **a node set to a grace
below the least it may be no longer starts**, where any number, 0 among
them, used to be taken. The least is fifteen minutes (900), or three times
what one request to the store may take with its tries where that is longer:
9 minutes 21 seconds as a node is set up by default, so fifteen minutes,
and more only where a request is given longer than by default
(`VELLEV_STORE_TIMEOUT_SECS`, `VELLEV_STORE_MIN_BYTES_PER_SEC`,
`VELLEV_UPLOAD_PART_MIB`) and `VELLEV_BACKUP_CLAIM_SECS` is raised too:
at its default of fifteen minutes the backup claim already refuses a
request of more than four and a half. The grace is how much longer than
a tenant's restore window a file nothing reaches any more is kept, and it
is all that keeps cleaning up from deleting a file a restore within the
window names: it has to cover a file being written a few minutes before
its commit (the tries to upload it, its copy to local disk and three tries
to commit: 4 minutes 6 seconds at most by default), a restore waiting up to a minute
for a clean-up to settle what it deletes, and what the clocks of the node,
the store and Postgres differ by. A node left at the default, an hour,
starts as before.

The least is a stop-gap, and covers a node set up near its defaults and no
more. It follows the store's bound only, and does not cover a long lease
with a long database timeout (a file waits for its commit through three
tries, each a quarter of `VELLEV_LEASE_SECS` or
`VELLEV_DATABASE_TIMEOUT_SECS` if that is shorter), a head file of more
than one part (16 MiB by default), a clock wrong by more than the grace,
or a flush or merge that takes longer than the grace. Nor does it cover a
reader still fetching a segment of several parts under a short restore
window of the tenant's own: each file is given two requests a part, 6
minutes 14 seconds a part by default. Until cleaning up goes by the
commits Postgres still holds instead of by time (DW-681, with DW-668), a
node whose lease and database timeout are both longer should have a longer
grace: more than what one request to the store may take plus three times
the lesser of a quarter of the lease and the database timeout, plus some
twenty seconds for the file's copy to local disk, with room to spare.
Raising one of the two alone may change nothing: it is the lesser that
counts, so a longer database timeout does nothing while a quarter of the
lease is shorter, nor a longer lease once a quarter of it is past the
database timeout.

Whoever builds on `vellev-node` gets the same refusal from
`Settings::check`, and only by calling it: `Node::new` takes its settings
as they are. `Writer::clean` and `Tenant::compact` take any grace still,
and say what the caller then answers for.

### Secrets on a pipe

`vellev serve --secrets-fd <n>` takes `VELLEV_DATABASE_URL` and
`VELLEV_API_KEYS` from a pipe the node inherits on descriptor `<n>`,
rather than from its command line, which any user can usually read, or its
environment, which other processes of the same user can. The flag is not
listed in `--help`; the README, under Run, gives what the pipe must hold,
how a supervisor hands it over, and what the pipe still leaves exposed.
Only these two take the pipe; the node's other settings, embedding keys
and an object store's credentials among them, are given as before. A node
started without the flag takes the two secrets as before.

With the flag, the pipe is their only source: **a node also given either
one on the command line or in the environment does not start**. It exits
with status 1, and on stderr, after `Error: ` on the first line, names the
variable, never its value:

```
VELLEV_DATABASE_URL is also set on the command line or in the environment; with --secrets-fd it comes only on the pipe
VELLEV_API_KEYS is also set on the command line or in the environment; with --secrets-fd they come only on the pipe
```

If both are set, it names `VELLEV_DATABASE_URL` alone. A secret given
empty or blank (for the keys, only commas and whitespace), on the command
line or in the environment, counts as unset. The pipe is read before this
check, so a start tried again needs a fresh pipe. To start such a node,
remove both variables from its environment, and `--database-url` and
`--api-keys` from its command line, and hand the values on the pipe alone.
A node of an earlier release does not know the flag and exits with status
2, as for any option it does not take.

On Linux the node is non-dumpable while it reads the pipe, so that no other
process of its user can open the pipe through `/proc/<pid>/fd`, and is as it
was once the pipe is closed. For those moments it can't be traced and leaves
no core dump.

With the flag, the node takes nothing about Postgres from the environment. One
started with a `PG*` variable the driver reads (`PGHOST`, `PGHOSTADDR`,
`PGPORT`, `PGUSER`, `PGPASSWORD`, `PGPASSFILE`, `PGDATABASE`, `PGSSLMODE`,
`PGSSLROOTCERT`, `PGSSLCERT`, `PGSSLKEY`, `PGAPPNAME`, `PGOPTIONS`) does not
start, and a URL without a password takes none from `~/.pgpass`.

### The database URL in logs

A query parameter of `VELLEV_DATABASE_URL` that the node does not read is
ignored as before, but its value is no longer logged, and its name only when
it is one other Postgres clients take. **A URL with a `#`, or with an `@`
after the host or in a parameter neither the node nor other Postgres clients
take, now stops the node starting**, as is an `sslmode` that is not one of
Postgres's: a `/`, `?` or `#` in a user name or password must be
percent-encoded. So does one the driver could never connect by, which a node
used to retry for ever: a port, `hostaddr` or `statement-cache-capacity` that
can't be read, port 0, percent-encoding that isn't UTF-8, a NUL character, an
empty `user` or `host` parameter, a host written percent-encoded or outside
ASCII, a port written in the `host` parameter, or a list of hosts. A `host`
parameter that is empty or has a port in it, or a host that is encoded, is
still taken where nothing goes by it: with a `hostaddr`, a password and
`sslmode=disable` or `allow`. The refusal names the part that is wrong.
Check the URL a node is given before it takes this release. A URL whose host is
an IPv6 address in brackets now also connects over TLS; a `~/.pgpass` line for
it is now matched by the address without the brackets (`\:\:1`, as libpq has
it).

### The database driver

The node reaches Postgres with sqlx 0.9.1 (0.8.6 before), which itself rolls
back a transaction given up while it was beginning. What it reads or checks
differently:

- `hostaddr` in `VELLEV_DATABASE_URL`, and `PGHOSTADDR`, give the address to
  connect to and no longer replace the host name. With `sslmode=verify-full`
  the certificate is now checked against the host name, not the address, and a
  `~/.pgpass` entry is matched by the host name too. **`PGHOSTADDR` now
  overrides the address of a host the URL names**, where the URL won before.
  Neither is used where the host is a socket directory. **Where the URL names
  no host, a node does not start** if either is given and `PGHOST` names no
  host either (unset, or a directory), or if `PGHOSTADDR` is not an IP
  address: the driver could reach a local Postgres, or the wrong host.
- `sslmode=verify-ca` now connects. In earlier releases the node panicked on
  it. **It does not prove which server the node reached**: it does not check
  the server's name, and it accepts any certificate from a trusted public
  authority as well as from `sslrootcert`. Use `verify-full`.
- **Before upgrading, check the database password and user name: change one
  that holds anything outside printable ASCII** (letters, digits, punctuation
  and space). Under SCRAM authentication the driver now refuses emoji, control
  and private-use characters, mixed right-to-left and left-to-right text and
  some others, and the node does not start.
- A value given as `options[name]=value` has its spaces and backslashes
  escaped by the driver. Remove any escaping done by hand, or it is doubled.
- Backslash escapes in a `~/.pgpass` password are now undone, as other
  Postgres clients do. A password written there unescaped that holds a `\`
  is now read without it.

The driver keeps what it read of the TLS files (`sslrootcert`, `sslcert`,
`sslkey`), so a node has it read them again every minute: a certificate or key
renewed on disk is used by connections opened after that. Replace a file
whole (write beside it and rename), so that none is read half-written.

### What a node answers

- **An identity token is refused before its `nbf`**, where it used to be
  taken: with a minute's leeway, as `exp` has, and also when `nbf` is not
  a number.
- **A tenant's vector indexes now count in what it is reckoned to take
  in memory**, where they were left out: a clustered index about 160 MB
  a million 768-dimension rows, and more in a segment that mixes
  collections, as its table of row places follows the span of the
  collection's rows; and the binary index of a collection of 4,000 to
  200,000 vectors about 140 B a row. With `VELLEV_MEMORY_MB` unchanged,
  a node lets the least recently used tenants go sooner than before;
  raise it by as much if the node has the memory to spare.
- **A tenant is now counted at what opening it took**, where that is more
  than its rows come to by size; where it is less, the reported figure is
  lower but the rows still decide what is let go. What tenants being opened
  hold counts too. For a tenant the node writes for, segments that a flush or
  merge writes afterwards count by their rows alone until the tenant is opened
  again; a read copy counts them at what loading them took. With `VELLEV_MEMORY_MB` unchanged a node can
  let tenants go much sooner than before; raise it if the node has the
  memory to spare. What loads and that correction alone put over the budget
  lets go no tenant used in the last 30 seconds (longer for one slow to
  open), nor the one used last, so the node can be over its budget:
  `vellev_memory_over_budget` says by how many bytes. A load ending while a
  sweep looked counts twice in that sweep, which can let go tenants one
  count would have kept, and read high: alert only on several sweeps in a
  row.
- **A new code, `model_unavailable` (501)**, where a node used to answer
  `unavailable` (503): it cannot use the collection's embedding model as
  it is set up, and will not until someone puts that right. Nothing was
  done; keep the request and send it again later, never drop it. `reason`
  says where the fault lies: `build`, `setup` or `provider`. A client of
  0.1 reads the code as `unknown` and gives up at the first node, where it
  used to try again.
- **A new code, `not_served_here` (421)**, for a request for a tenant
  the node is not set to serve (`VELLEV_TENANTS`, every tenant by
  default): a read or a write of its data, its keys, backups and
  restores, making and dropping it. Nothing was done, and nothing was
  sent on to another node. A client of 0.1 reads the code as `unknown`
  and gives up at the first node.
- **A failure may say more**, in fields that are absent when there is
  nothing to say: `limit: {name, max}` when a request asks for more than
  the node allows, `missing` when something it names does not exist
  (`tenant`, `collection`, `object`, `key`, `backup`, `restore_point`,
  `route`), and `reason` as above.
- **`GET /v1/limits`** tells any key the most a request may ask for:
  `results`, `candidates`, `oversample`, `body_bytes`,
  `restore_window_secs`, `deleted` (objects one request deletes by filter)
  and `reads_at_once` (reads the node answers at once).
- **A hybrid search that ranked by the words alone says why**, in
  `degraded_by`: `unavailable` or `model_unavailable`.
- **A request for none**, `limit: 0`, is refused as before, without a
  `limit`.
- **A collection can only be made with a model the release runs**: any
  other is `invalid` (400), where it used to be made and every write to it
  refused. Making again a collection that is there exactly so still
  changes nothing.
- **A lasting embedding fault is logged at most once in 20 seconds** for
  each way of embedding and each `reason`, whatever the model does
  meanwhile. A model that
  refuses every request is not asked again within 20 seconds of the first
  refusal, though requests on their way to it when the fault first shows
  each still reach it once. A model that answers some requests and
  refuses others goes on being asked.
- What a model's server says is logged and passed on without what is
  shaped like a key in it: see the README for the shapes.
- An OpenAI endpoint's `model_not_found` and `invalid_api_key`, Bedrock's
  resource not found, a model directory the node may not write, and
  vectors of another size than the collection's are `model_unavailable`.
  Everything else that stops a text being embedded is `unavailable`, as
  before.

- **A restore is made once.** `POST /v1/tenants/{tenant}/restore` takes
  `x-vellev-request`, as writes do: asked for again under the same name
  within a day, on any node, it is answered as it was and restores
  nothing more. The client crate names every restore. One that fails, or
  is cut short by its node, once its commit was begun is answered as made
  if it was, and otherwise `uncertain` (503): ask again by the same name.
- **New answers to a restore**: `conflict` (409) while another restore of
  the tenant runs, or while it is being backed up or restored from a
  backup; and 422 with `invalid` when a request name is used again for a
  restore to another state.
- **`Restored` carries `incarnation`**, the tenant's incarnation the
  restore was made in, with `position`: what a read must have caught up
  to. A node of the release before sends none, which reads as 0.
- **Writes are refused as `unavailable` (503) while a restore runs**, and
  nothing of them is made.
- **A tenant's backups are its own, and a cluster's backups are its own.**
  Each tenant has a lineage, given when it is first made; each cluster an
  id. A backup says both and lies under both in the backup store
  (`_backups/{tenant}/records/{lineage}/{cluster}/`, its files under
  `_backups/{tenant}/data/{lineage}/{cluster}/`, beside where the release
  before kept its own). A tenant made again
  under a removed tenant's id is another tenant: it neither lists nor
  restores from the backups of the one before, and is given none of its
  keys. A cluster prunes and purges only the backups it took, so one
  backup store may serve several clusters. Backups taken before this
  release say neither and are not carried over.
- **Restoring `{"backup": id}` restores only the tenant's own backup**,
  and no longer makes a tenant the cluster does not have: both are
  `not_found`. A cluster that lost a tenant asks to
  `{"adopt": {"backup": id, "with_keys": false}}` instead (`--adopt ID`,
  `--with-keys` on the command line): the tenant is made if there is none
  and, with the commit that restores it, becomes the tenant the backup is
  of. Nothing of the backup is the tenant's if the restore fails. The
  tenant is given the backup's keys only with `with_keys`, which brings
  back a key revoked after the backup was taken. Only a tenant never
  written to and without keys adopts; any other is a `conflict` (409).
  So is a restore from a backup that lists a file no longer in the backup
  store, which says which backup and which file, and was a 500 that said
  neither. So is a commit refused while a tenant is taking a backup up, and the
  restore of an adoption that finds it no longer noted for the lease that
  commits it, as when it was given up meanwhile: nothing was restored, and
  the adoption may be asked for again. A node that lost the tenant to
  another while it adopted answers `unavailable` (503), to be tried again.
- **Two new codes, both 409**: `empty`, for backing up a tenant that has
  committed nothing, which answered 201 with a backup of nothing; and
  `purging`, with a `Retry-After`, for making a tenant whose id is still
  being purged, which was `conflict`. The `Retry-After` is the least the
  purge may still take, not when it will be done: until the purge is due
  and a node next looks, and no account of a purge that failed and whose
  claim is running out, which may add up to `VELLEV_BACKUP_CLAIM_SECS`.
  Asked again after it, the node says `purging` again, with another. A
  client of the release before reads either code as `unknown`. Neither is
  one to send again at once: the Rust client takes both as final, and
  whoever makes a tenant again waits at least the `Retry-After` out.
- **A removed tenant is purged under a renewed claim**, by one node, which
  deletes nothing of a tenant made again under the id meanwhile; a purge
  that fails once it has sent a delete is taken up again when that claim
  has run out, not before, so that no delete of unknown fate is on its
  way when the id is taken again; and the
  tenant is looked over again for a day after, for files that landed
  late. A backup claim is held for `VELLEV_BACKUP_CLAIM_SECS` (15 minutes;
  at least three times what one request to the store may take with its
  tries and half a minute more, 10 minutes 51 seconds as a node is set up
  by default) and renewed,
  where it was held for six hours.
- **`Backup` says its `lineage` and its `cluster`.**
- **New settings**: `VELLEV_BACKUP_CLAIM_SECS` and
  `VELLEV_BACKUPS_SCHEDULED` (true; false has a node back up only when
  asked); see the README.
- **A delete by filter deletes at most 8,192 objects.** With no `limit`
  it is refused as `invalid` (400), deleting nothing, if more pass; it
  used to delete however many did. With `limit` (1 to 8,192) it deletes up
  to that many and says how many; fewer than the limit means none were
  left. Send it again, **each time under a new `x-vellev-request`**, until
  it deletes fewer than the limit. The deletes by filter of one request
  count together, one with no limit for 8,192, and a request whose
  deletes may come to more is refused. A refusal for asking to delete
  too many, by a limit past the most, by limits that come to more, or by
  a delete with no limit that more pass, says so in
  `limit: {name: "deleted", max: 8192}`.
- **A read may be turned away** as `unavailable` (503) with
  `Retry-After: 1`, when the node is answering as many searches, listings
  and counts as it does at once. One tenant may have all of them while no
  other asks; while a read waits whose tenant has less than half, no
  tenant with half or more is given another. A read turned away does not
  count against its tenant's rate, unless it had something costly done
  first: the coordinator asked (a `strong` read, or one after a position
  the node had not reached), a copy of the tenant opened, or its text
  sent to a model. What it only waited for another read to have done is
  counted for that read alone. A text of up to 1,024 bytes embedded
  lately is not sent again, so a search by a new text that is turned
  away is counted once for that; further turn-aways of the same text are
  free, while its vector is kept (a text of up to 1,024 bytes whose
  embedding succeeded; the cache holds 1,024 texts and, when it is full,
  drops the one first asked longest ago, asking it again not making it
  newer); and the search answered at last is counted like any other. Ask
  again after the wait.
- **A search waits at most ten seconds for its text to be embedded**
  (`VELLEV_EMBED_QUERY_SECS`, 120 at the most), by a model the node runs
  itself as by one it calls. `nearest` is then refused as `unavailable`
  (503); `hybrid` answers by the words alone, with `degraded_by:
  "unavailable"`. Searchers waiting on the same text are all told the
  first asker's failure at once, where each used to ask in turn.
- **`VELLEV_LOCAL_THREADS` caps the threads a local model runs on.** Unset,
  a model takes all the node's cores but one, as it always did; a lower
  number leaves more cores to searches while the node embeds, and a number
  above the node's cores is the cores. No default has changed.
- **A node embeds only with what it is set up for.** Its own local model
  (`VELLEV_LOCAL_MODEL`) and those it allows
  (`VELLEV_LOCAL_MODELS_ALLOWED`), as many loaded at once as
  `VELLEV_LOCAL_MODELS` (2), each let go after
  `VELLEV_LOCAL_MODEL_IDLE_SECS` (900) unused but the node's own; and
  Bedrock in the regions of `VELLEV_BEDROCK_REGIONS`, by default the
  node's own region. A collection made with anything else is `invalid`;
  one there already is `model_unavailable` (501, `reason: "setup"`) for
  searches and writes until the node is set up for it. A node told what
  it cannot do does not start. It keeps what it knows of 64 models
  served elsewhere at the most.
- **Searches no longer starve writes on a local model, and a write is
  not given up on for waiting its turn.** A write has a run after every
  two runs of searches. It is `unavailable` only when it has waited
  `VELLEV_EMBED_DOCUMENTS_SECS` (60) with the model not at work: only a
  vector made is, and the time of a load that ends loaded is not held
  against it; that of a load that fails, or a run that fails or panics,
  is. A write waits out a load under way, up to the ten minutes a load
  is given, and is given up on within that time of the load failing, or
  of the ten minutes ending: eleven minutes with the default. Writes are still served first
  come, first served: nothing is promised of fairness between tenants,
  and long searches from anyone delay everyone's.
- **A run of a local model is sized by what it costs**, its texts times
  the longest of them, as the model pads them, counted in bytes for the
  densest text there is: 32 texts of up to 64 bytes, 8 of 256, 4 of 512
  or more, each counted as it is sent, with what its collection puts
  before it. On `bge-base-en-v1.5`, in a release build on an Apple M2
  Max busy with other work, a run was measured at about a second
  whatever the text, where 32 rows of JSON of 256 bytes in one run took
  three. The price is that a run of prose is a quarter or so of what
  the model could take: with searches always waiting, bulk writes of
  prose of 65 to 2,047 bytes are up to about five times slower. With no
  searches waiting, bulk loading is unchanged. Load in bulk by embedding
  outside the node and sending the vectors.
- **A text is cut to 51,200 characters before a local model is given
  it.** No model here reads more than 512 tokens of a text, so most
  vectors are unchanged. One can differ only where the text before the
  cut, short of any word the cut splits, comes to fewer than 512 tokens,
  as where much of it is what a tokenizer makes one token of or none:
  unbroken runs of more than a hundred letters and digits, such as long
  hex, white space, control characters and characters of no width. A
  text-embeddings-inference server is given the whole text, so of such a
  text it reads further than a local model does.
- **Bedrock calls are the node's**, ten in all, shared among the regions
  it calls and every size of Titan in a region, each region with a call
  kept for searches: writes have 8, 4, 2, 1 or 1 calls at once in each
  of one to five regions, where every model, region and size had ten of
  its own. Only `amazon.titan-embed-text-v2` and
  `amazon.titan-embed-text-v2:0` are Titan's names. A region not
  reached is not tried again for five seconds; one that answers, though
  it be to refuse or throttle, has been reached; and a node with no AWS
  credentials is `model_unavailable` (`reason: "setup"`), not a region
  out of reach, as is one whose instance metadata service is not there
  to connect to for a moment, for the 20 seconds a fault stands; a
  metadata service that is connected to and does not answer in time is
  a failure that may pass.
- **A write through Bedrock or an HTTP endpoint** is given up on when
  nothing has been answered with vectors, for anyone, for
  `VELLEV_EMBED_DOCUMENTS_SECS` (60), where a call to an endpoint had
  two minutes in all and a text sent to Bedrock two minutes. A write of
  many batches is no longer bounded as a whole.
- **The node's own key for an endpoint is taken out of what it says
  wherever it is**: any run of eight characters of it or more, in any
  case of ASCII letters, however JSON or percent-encoding escaped it.
  Up to seven in a row stay, and anything escaped twice over.
- **What an HTTP endpoint says in refusing is passed on without the
  start of a key**, where looking for keys ends, four kilobytes in, or
  where what it said was cut off or may have been. What it said is
  known to be whole only when the endpoint said how much it would send
  and sent it: by `content-length` with no coding, in chunks with
  `chunked` the last of its codings, or over HTTP/2 when the stream
  ended. Otherwise whatever run of a key's characters it ends with is
  left out, with any part of a character or of an escape it was cut off
  in; and the start of the node's own key, four characters or more, is
  left out of the end whatever the framing. What still gets through, of
  other keys than the node's own, is listed in the README: pieces
  followed by any other character, keys split across lines or JSON
  strings, shapes the node does not know (`gsk_`, `xai-`, `ghp_`, Azure,
  Cohere, AWS secrets), keys in named JSON fields or echoed headers, and
  a key straight after a letter. Every endpoint is reached through one
  client.
- **A refusal for a local model or the startup error names models as
  the node was told them**, `BAAI/bge-base-en-v1.5` and not the
  `Xenova/` name the release lists it by.
- **Before you upgrade** a node that embeds:

  - A key in `VELLEV_EMBEDDING_KEYS` must be sixteen characters or more
    with no space in it, or the node does not start: a node that starts
    today with a shorter one would not. Leave the key out if the
    endpoint needs none.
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
- **New settings**: `VELLEV_READS_AT_ONCE` (256), `VELLEV_READS_WAIT_MS`
  (500), `VELLEV_CACHE_LOADS` (2), `VELLEV_STORE_TIMEOUT_SECS`,
  `VELLEV_STORE_MIN_BYTES_PER_SEC`, `VELLEV_UPLOAD_PART_MIB` and
  `VELLEV_DATABASE_TIMEOUT_SECS`; see the README.
- **A hybrid search scores far fewer rows exactly.** Its vector search
  scored `candidates × oversample` rows exactly (12,800 by default, nearly
  every row of a mid-sized collection); it now scores `limit × oversample`,
  and at least `candidates`: 1,280 for ten results by default. The budget
  is per segment that shortlists by one-bit codes; the segments with a
  clustered index (over 200,000 rows) share one budget between them, less
  the nearest few each scores of its own; a segment too small to
  shortlist is scored whole, as before. Unflushed rows are scored whole
  too until a collection has 1,024 with a vector applied since the
  checkpoint and more allowed than a segment scores whole; past that they
  are coded one bit a dimension and shortlisted as a segment's are, the
  first 1,024 scored exactly besides (burst plan F2b). A search
  that names no `oversample` has a budget of no more than 2,048 rows
  whatever its `limit` (or `candidates`, if larger), the default being
  lowered for large limits (checked by a recall sweep on 118,609
  bge-base rows with 500 prefixed questions: at 2,048 the fused results
  match an exact vector leg's at a worst mean overlap of 0.9992; 1,024
  left too thin a margin); one that names an `oversample` scores as many
  as it asks for. **A caller that named an `oversample` for hybrid now
  scores `limit/candidates` times fewer rows than it did** (10/100 with
  the defaults): multiply it by that to keep the old recall. Results can
  differ where the vector search's index would have needed more rows to
  find the nearest: name a larger `oversample` to have them.
- **A restarted node opens what it lately served before it is read**
  (`VELLEV_WARM_TENANTS`, 16; 0 for none): it keeps a list of those
  tenants in its cache directory and opens copies of them as it starts.
  It stops once its share of the memory budget is filled, counting the tenants
  being opened at that moment: one large open while the node starts can end it
  early. What it had not come to drops off the list at its next write, so a
  later start does not warm it either, unless it was used since.
  Opening a tenant fetches the logs it replays sixteen at a time, named by
  the commits the coordinator records, rather than one after another.
- **Metrics for Prometheus**, on a listener of their own: set
  `VELLEV_METRICS_LISTEN`. Requests are timed whole and by stage, and
  searches report the rows they scored and how much their filter allowed;
  see the README. `vellev-storage`'s `State` gains `search_counted`,
  `keyword_counted` and `hybrid_counted`, which add what a search did to a
  `Work`; the uncounted forms are unchanged.
- **Vectors are never held in memory by a node with a cache directory**,
  unless each copy fetched is taken away again before it is read. A tenant
  whose vectors the cache cannot take, or whose disk does not answer, does
  not open, and is `unavailable` until it does.
- **A merge gathers its vectors in the cache directory**, in a file of its
  own that becomes the merged segment's copy: what it holds in memory falls
  by its vectors' bytes at every stage but their upload, where it holds a
  part of them, rounded up to whole 4 MiB pieces, and 4 MiB more, or all of
  them if that is less, as `VELLEV_UPLOAD_PART_MIB` sets; and the disk is
  written as it gathers, not after it uploads, and holds that file for the
  whole build. A merge with too little room for it, and as much again or a
  gibibyte, is skipped, as `no_room` in `vellev_merges_ended_total` and in
  `vellev_merge_spills_skipped_total`; `vellev_merge_spill_bytes` and
  `vellev_merge_spill_failures_total` are new too. A round now cleans up
  whether or not its merge failed. Nothing stored changes, and a node with
  no cache directory gathers in memory as before. `vellev-storage`'s `Blobs`
  gains `spills`, `put_spilled` and `spilled_up_in_parts_of`. A store over
  another forwards `spills` for its merges to gather on disk, or they gather
  in memory; one that forwards `put_spilled` forwards
  `spilled_up_in_parts_of` too, or its merges are reckoned to hold whole
  frames as they go up.
- **Three things about the disk cache show in the metrics** (DW-1174):
  `vellev_cache_copy_failures_total`, copies the cache failed to make;
  `vellev_cache_vectors_held_total`, segments' vectors held as built or in
  memory as their copy was taken away each time it was fetched; and
  `vellev_cache_loading_wait_seconds`, how long each wait for a turn at a
  large file took.
- **Every object read carries `version`**: 32 hexadecimal characters, a
  hash of its properties and vector (docs/compatibility.md says exactly
  how), from `GET …/objects/{id}`, `/list`, `/nearest`, `/keyword` and
  `/hybrid`, whether or not the vector is sent along. Opaque: compare
  for equality only. The same content has the same version under any
  id, on any node, after any restore; a vector-only change gives a new
  one; an object changed and changed back has its old one. It is
  computed as an object is answered, never stored: in the same runs as
  below, about 1.6 µs an object with a 768-dimension vector (`get` 0.4
  µs → 1.6 µs; a page of 1,000 with versions 1.7 ms, where writing that
  page as JSON with its vectors takes 15 ms and without them about 0.3
  ms; a top-100 search gains 0.2 ms on 38 ms), and under 0.2 µs with a
  2-dimension one. On x86-64 the version costs about 1.6 µs per
  768-dimension object with the SHA extensions (Zen and later, Ice Lake
  and later); without them about 9 µs, which is about 9 ms of CPU per
  1,000-row page: check for `sha_ni` in `/proc/cpuinfo` on your hosts.
  On aarch64 the fast path takes `sha2`'s assembly backend, which
  `vellev-core` now builds with there.
- **A write can be made only if an object is still at a version**:
  `only_if_version` in the body of `PUT` and `PATCH …/objects/{id}`, as
  `?only_if_version=` on `DELETE …/objects/{id}`, and on `upsert`,
  `patch` and `delete` in `POST …/changes`. At any other version the
  write is refused as `conflict` (409) and `version` in the failure says
  the one the object is at; a `patch` with `only_if` too must pass both,
  and a `patch` refused by `only_if` now says `version` as well. On an
  object that is not stored, a conditional write is `not_found` (404,
  `missing: object`), as a `patch` is; a plain `delete` of one still
  changes nothing. A change that leaves the content as it is is still
  `unchanged`, and the version stays. In a batch, one change at a stale
  version refuses the whole batch, as `only_if` does; a request named
  again (`x-vellev-request`) is answered as it was, version and all. A
  node of 0.1 refuses the field in a body as one it does not know, so a
  conditional `PUT`, `PATCH` or batch is never made unconditionally by
  mistake; **but it ignores `?only_if_version=` on a `DELETE`, and
  deletes**. Until every node is 0.2, send a conditional delete as a
  `delete` in `POST …/changes`, which is what the client crate's
  `delete_if_version` does. `DELETE …/objects/{id}` now refuses a query
  parameter it does not know as `invalid` (400), where 0.1 ignored it.
- **A page of a collection costs its own size.** `/list` used to find
  and sort every row of the collection for each page, so walking a
  collection of N rows cost about N²/page. Measured in process, release
  build, random ids, several segments and a memtable, before → after: a
  page of 50 from the start of 4M rows 460 ms → 0.8 µs, of 1,000 483 ms
  → 9 µs, of 50 from the middle 282 ms → 0.6 µs; a page of 50 under a
  filter half the rows pass 246 ms → about 0.5 ms; a whole walk of
  300k rows at page 50 77.9 s → 15 ms, of 4M rows at page 100 (about
  3.7 hours before, by its per-page cost) 0.3–0.5 s, and under that
  filter about 10 s. A filter few rows pass was and stays microseconds
  a page. The live rows are now kept in key order for this, which costs
  a lookup a little: on an idle machine, `get` 250 ns → 208 ns (noise),
  writing 4M rows in commits of 8,192 34.3 s → 33.5 s (bulk 13,828 →
  13,340 objects/s, group commits unchanged), opening 4M rows from
  their segments about 12% longer, resident memory about 10% more.
  Searches are unchanged.
- **Merge builds can be given an allowance.** `VELLEV_MERGE_BUILD_BYTES`
  bounds what merge builds plan to hold between them, and
  `VELLEV_MERGE_BUILDS` sets how many run at once. Unset, neither limits
  anything.
  A merge that gave its turn back while it waited to commit is now dropped
  once a restore is under way, allowance or none; should the restore fail,
  its segments are merged again.
  `vellev_merge_cap_short` and `vellev_segments_full_unclustered` are new.
- **A node bounds what writes waiting for their commit hold**, by default a
  sixteenth of its memory (`VELLEV_WAITING_WRITES_MB`, 0 for no bound). Busy
  nodes and tenants get new 429s. 2 GiB nodes get new 413s too. By estimate,
  on 2 GiB: rows of one number, 100 bytes of body each, from about 14 MiB;
  `text[]` of one-letter texts from about 9 MiB; rows of 640 bytes of text
  the node embeds at 768 dimensions from about 17,400. Smaller nodes get
  more: long texts are counted about twice, so on 512 MiB, where the bound
  is 32 MiB, a body over about 16 MiB of them is refused. A write with no
  `Content-Length`, or of 256 KiB or less, never waits, so a busy node can
  refuse it with 429 each time. So can a retry of a write already made,
  until there is room. Over 256 KiB, send a `Content-Length`.
- **A very slow upload can be refused**, with 408: the body of any request
  but a query must arrive at 256 KiB a second once ten seconds have passed
  (`VELLEV_LEAST_BODY_KIB_PER_SECOND`, 0 for no least speed). New:
  `vellev_write_bodies_being_read_bytes`.
- **A merge keeps its tenant.** A node over its memory budget no longer
  stops a merge to let its tenant go: a tenant whose merge has planned is
  kept, begins no further merge, and is let go once the merge ends, or
  after 15 minutes. A use of the tenant ends that. Its memory then counts
  above the budget for as long as the merge runs, so keep the hard line
  below. What a stopped merge still holds no longer counts against the
  budget; what a store keeps of an abandoned one does.
  `vellev_merges_stopped_for_budget_total` stays at 0.
  `vellev_let_go_spares_total` and `vellev_tenants_spared_bytes` are new.
- **A node bounds its unflushed rows in bytes**, refusing writes with 429 and a
  `retry-after`: past `VELLEV_UNFLUSHED_MB` of unflushed rows across its
  tenants (an eighth of `memory.max` unless set), and while its anonymous
  memory is within ten points of the hard line. While flushes work the
  last write let in can pass the bound, by less than itself; while they fail,
  one more write per tenant can. Tenants holding the most are
  flushed early, so there can be more, smaller segments. No merge is begun
  that does not fit under the hard line, a smaller one being made if one
  does. `VELLEV_UNFLUSHED_MB=0` turns off the bound, not the memory line. New:
  `vellev_writes_held_for_memory_total` and
  `vellev_merges_skipped_total{reason="no_room_in_memory"}`. This does not
  bound a node's memory: large writes can still get it killed, even one sender
  at a time (in tests on 2 GiB, 20 of about 30 MiB at once, and one sender of
  33 MiB writes back to back).
- **A write that would by itself hold more than `VELLEV_UNFLUSHED_MB` is
  refused** with 413 and the new code `too_large`, naming the new limit
  `held_bytes`. A client of an earlier release reads both as `unknown` and
  does not send it again. A bulk load or an import whose batches were taken
  before may now be refused on a small container: send smaller batches.
  `vellev_api::Code::TooLarge` and
  `vellev_api::Bounded::HeldBytes` are new.
- **Merges are stopped at a hard line on measured memory.** A node whose
  cgroup has a `memory.max` watches its anonymous memory, and at
  `VELLEV_MEMORY_HARD_LINE_PERCENT` of it, 85 unless set (0 for no line),
  stops the merge planned last and lets its tenant go if nothing is using
  it. Counted in `vellev_hard_line_stops_total`, among
  `vellev_merges_stopped_total{reason="let_go"}`, and the tenants in
  `vellev_tenants_let_go_total{reason="hard_line"}`.
- **`vellev_merges_stopped_total{reason}` is new: merges stopped or cut off
  as a hold on a tenant is lost, each once, by why.
- **A large segment is no longer merged with a few small ones.** Segments
  are merged together only where the largest of them holds no more live rows than the
  rest together, one of fewer rows than `flush_rows` counting as that many.
  A large tenant has merges write far less, and can have more segments for a
  search to visit. A segment half dead is still rewritten on its own.
- **`vellev_merges_skipped_total{reason="over_cap"}` is new**, for a cap on
  what a merge's build may hold, which nothing sets yet. So is
  `vellev_merge_reckoning_over_plan_total`, which counts, cap or none, a
  merge that gathers over 2.6 times what was planned for it, and logs it as
  an error.
- **A tenant's flushes no longer wait behind its merges.** They run on a
  task of their own, so a flush due while the tenant's merge builds
  commits in a flush's own time, where it waited for the build. A merge
  flushes what is due before its commit, so `vellev_building_held_seconds`
  reads less for `merge_commit` and more for `flush`. A tenant's merges
  may see more than one clean, as cleaning up goes on beside them, and
  `vellev_building_held_seconds{holder="clean"}` can count a little more.
  `vellev_merge_phase_seconds{phase="turn_idle"}` is new: each wait for the
  building lock with a merge turn held, 10 s at the most, after which the
  turn goes back and the merge goes on without one. *(From item 13 it is the
  commit's wait only: a merge plans with no lock, and the `merge_plan` holder
  is gone from `vellev_building_held_seconds` and
  `vellev_building_wait_seconds`. A merge that plans while a restore is
  under way is dropped at once, as `stale` in `vellev_merges_ended_total`,
  even if the restore is then given up, and is made at a later round.)*
  `vellev_merge_commits_waiting_bytes` is new: what merges hold now that
  gave their turns back to wait to commit. Nothing limits how many do but
  one to a tenant, so a node can hold a built segment for each tenant
  beside the builds its turns allow. It is in no total a sweep answers, as
  those bytes leave in seconds by themselves.
  `vellev_tenants_given_up_total` counts a panic on either task, two at
  once on one tenant counting twice, and the line logged for it now reads
  "a tenant's task panicked" with the task named.
- **A sweep waits on no tenant, and its flushes and releases are
  bounded.**
  - *Keeps.* A tenant chosen to be let go whose building lock is busy is
    kept for a later sweep. `vellev_sweep_tenants_kept_total` gains a
    `reason` label: `held`, as before, for one something else holds, and
    `building` for one kept only for its busy lock. Their sum is the count
    the unlabelled series gave. It counts copies, under `held`, and
    tenants kept as they idled.
  - *Keep spells.* `vellev_sweep_kept_seconds` is new, with the same
    `reason` label: each spell sweeps over the memory budget kept a tenant
    for one reason, from the first sweep that kept it for that reason to
    the last: to a sweep's resolution, so a keep by one sweep reads 0 s,
    however long to the next. It times only tenants written for and kept
    over the budget, so it counts fewer keeps than
    `vellev_sweep_tenants_kept_total`.
  - *Flushes.* A tenant taken out has its building lock from then on,
    with the flush before letting go made under it, so nothing comes in
    between and whatever queued for the lock ends with the hold. (One kept
    as long as it is kept at the most is taken though the lock is busy,
    and is not flushed.) A sweep's
    tenants go together, two flushing at a time, with 30 s for all those
    flushes. A flush cut once its checkpoint was adopted went through, and
    is not skipped. `vellev_let_go_flushes_skipped_total` is new and counts
    let-go flushes not made or not known to have landed: cut or not
    reached by the sweep's deadline, cut in the commit, or with the writer
    already closed. Their rows replay unless that commit landed; the
    tenant goes all the same. None is a flush that failed.
  - *Releases.* Each tenant gives its lease up as it is let go, four at a
    time, and a sweep's releases are over 5 s after its last flush ends,
    or after the 30 s if that comes first; one not begun by then is not
    sent, and runs out. A tenant with nothing to flush gives its lease up
    at once, and a sweep takes at most 35 s. An opening that fails gives
    its lease up within the same 5 s, where it waited on the release with
    no bound. Shutdown gives its tenants' leases up the same way, each as
    its opening resolves, four at a time and all within 5 s, where it gave
    them up one after another. Those not given up by then run out with
    their lease. An opening still running then is not waited for, and
    its lease is not renewed: it runs out. A sweep or a shutdown logs one
    warning counting the leases it did not give up, not one for each.
    The 30 s, the two flushes and the four releases at once, and the 5 s
    are fixed at these defaults for a node run as `vellev`, with no
    `VELLEV_*` variable: only an embedder of `vellev_node` sets them, as
    `Settings` fields.
  - *The flush wait.* `vellev_flush_to_let_go_seconds{part="wait"}` no
    longer reads a wait for the building lock, which a sweep tries and
    never waits for. It reads the wait, with that lock held, for one of
    the sweep's two flushes: nothing for the first two tenants of a sweep
    with rows to flush, as long as those take for each after them, and 30
    s for one never reached. A tenant with nothing to flush adds no
    sample, as before. Neither that series nor a bench's eviction flush
    mark is comparable across this change. That wait is also told in its
    two halves, as `{part="queued"}`, for a let-go that had a slot, and
    `{part="not_reached"}`, for one the deadline came to first.
- **A filter as deep as the limit is taken from a person reading a ruled
  collection**, where the access rule joined to it made it too deep. To
  that end an `and` at the root of a filter no longer counts towards the
  32 levels, for any caller, and in `Filter::compile` of `vellev-index`.

### Numbers are read exactly

- **A node now stores the number it was sent.** `serde_json` was built
  without `float_roundtrip`, and read about three in ten doubles with a
  full set of digits as a neighbouring double: `-2.3624865652539077e-47`
  came back `-2.3624865652539072e-47`. Every number property written
  through the API was open to it; vectors were not, an `f32` surviving
  the older reader. Numbers stored before stay as they were stored, so
  a filter for a number equal to the one a client sent may miss an
  object stored before this release, which holds its neighbour, and
  find it once the object is stored again.
- It costs time reading JSON: a request of 200 vectors of 768 dimensions
  parses in 7.7 ms where it took 4.1 ms, one of 1536 dimensions in
  15.3 ms where it took 7.9 ms. Against the rest of a write it does not
  show: storing vectors through the API measured 100 to 120 microseconds
  a vector of 768 dimensions and 220 to 290 a vector of 1536 both before
  and after, the runs differing more among themselves than across the
  change.
- **This must be on every node before an import keeps a ledger there.**
  The ledger's hash is of the object as Weaviate holds it; a node that
  stores another number makes every object with such a number look like
  another writer's.

### vellev import weaviate

- **A catch-up deletes only what the import stored.** It used to delete
  every object of the collection that Weaviate did not hold, whoever
  wrote it. The import now keeps a ledger in the tenant,
  `vellev_imported_CLASS`, and replaces or deletes an object only while
  it is exactly as the import left it; anything else is left, and marked
  in the ledger. The README states the rule. Each replacing and each
  deleting is conditional on the version the object was read at, so that
  nothing another writer does to its properties or its vector between
  the import's read and its write is lost.
- **Nothing is deleted until Weaviate has been walked, and then only
  within a bound**: `--max-deletes` (1000) and `--max-delete-fraction`
  (0.05) of a class, the fewer. A run that finds more gone deletes none
  and fails, as does one told to delete nothing, `--no-delete`, while
  anything is gone. The last object of a class is never deleted unless
  a run may delete all of one. Each object is asked for twice,
  `--confirm-secs` apart, with Weaviate ready and the class's shards
  loaded, before it is deleted.
- **A class made again in Weaviate is not taken for the one imported**:
  the run stops, unless given `--accept-remade`.
- **A class that gained a property is caught up**, the property added to
  the collection, where a run used to fail. A class that no longer fits
  is refused with every reason.
- **A collection an earlier release imported is not caught up by a
  plain run of this one.** It has no ledger. The run takes it up: what
  it holds exactly as Weaviate does becomes the import's, and
  everything else of Weaviate's, which is whatever Weaviate gained or
  changed since that import last caught up and whatever holds a number
  read the old way, is **not copied**. It is counted as `withheld` and
  the run fails, every time, saying so. What the collection held that
  Weaviate did not is noted, once, as `unknown`, and not deleted. The
  remedy, if nothing but an import has ever written to the collection,
  is one run with `--sole-writer`, which stores and replaces what was
  withheld, and `--delete-unknown` beside it, which deletes what was
  noted, within the usual bound, if it is still as it was noted. If
  something else has written to the collection, `--other-writers`
  leaves all of it alone for good, in one run, and no later run copies
  over it, deletes it or stores it again, whatever that run is told. It
  marks so only what the collection lacks or holds otherwise than
  Weaviate does, on the first run as on a later one; what both hold
  alike stays the import's. It is said of every class of the run.
  Otherwise import into a collection made anew.
- **`vellev import finalise`** ends an import: it drops the ledgers and
  notes that the collections are no longer imported.
- **The exit status says what is left**: 0 when everything that is the
  import's is settled, whatever another writer has done beside it; 3
  when Weaviate was written to behind the catch-up and another run is
  all it takes; 1 otherwise. `--strict` fails as before on anything of
  another writer's.
- **The report is exact, and the same every run.** An object deleted
  from Weaviate between being listed and being fetched is deleted in the
  same run. `changed` no longer counts objects stored again unchanged.
  New fields: `kept`, `withheld`, `unknown`, `barred`, `left`,
  `pending`, `budget`, `refused`, `imported`, `verified`,
  and `ended` beside the classes. An object gone from Weaviate that
  stays in the collection as another writer's keeps its ledger entry,
  and is counted as `left` on every run, until the collection no longer
  holds it.
- **`--verify` and `--verify-all`** compare what a collection holds with
  what Weaviate does, object by object, and change nothing. They fail
  on what a run that imports fails on, and `--verify-all` counts what
  the collection holds that the ledger has no entry for.
- A class whose import was ended is passed over by a run of every
  class, and refused only when named.
- **A collection is caught up only from the Weaviate it was imported
  from.** `--from-name` names one whose address changes between runs.
  `--created-as` and `--updated-as` must stay as they were.
- `--skip-refused` passes over an object vellev cannot hold, and reports
  it, where a run otherwise stops at it.
- A catch-up no longer holds every id of a class in memory, and fetches
  and stores by the page where much of a page changed.
- A request Weaviate turns away with 429 or 408, or whose answer is cut
  short, is asked again, as a failure of the server was, and for
  `--patience-secs` (600) rather than five times.
- A request the node turns away (429) is asked again, waiting as long as
  it says, for `--stall-secs` (900) before the run stops. `import
  finalise` takes the same. Either says each minute that it is waiting.
- `--per-second` holds after a stall too, where the time lost used to be
  made up in a burst, and covers the objects a catch-up fetches one at a
  time. A rate that is not a number is refused.
- `--page` is the node's limit on results unless given, where it was
  100. `--batch-bytes` is the most bytes sent to the node in one
  request, 8 MiB unless given; a request carries at most 8,192 changes
  besides, what a node commits together with other writers' requests.
- Two runs with the same state file: the second is refused. Two with
  different ones are not kept apart, but the ledger is written only over
  what was read, at the version it was read at. A run that finds it
  written under it by another import stops; one that meets a late write
  of its own import carries on where it is copying or removing that
  object, and otherwise stops saying to run it again. Carrying on, it
  asks Weaviate again for an object whose entry is of a later change than
  it read, and stops where it was removing an object Weaviate holds
  again. A run also stops at
  its end if the note of a collection is gone, or names no run or one
  other than itself, unless the import of it was ended.
- A node of 0.1 among those asked refuses a write conditional on a
  version; the run stops at it, saying so, with or without
  `--skip-refused`.

### vellev-client

Breaking:

- `Options` is `#[non_exhaustive]`: it can no longer be written as a struct
  literal, with or without `..Options::default()`. Write
  `Options::default().timeout(..).attempts(..)`; there is a setter for each
  field, and the fields can still be read and assigned.
- `Error` is `#[non_exhaustive]`, as are its variants `Api`, `Limited` and
  `Partial`: a `match` on an `Error` needs a wildcard arm, and a pattern
  naming one of those variants needs `..`.
- **What `Options::attempts` bounds has changed.** A request is sent at
  most `attempts` times and one less than there are addresses, not at most
  `attempts` times: an address that answers `model_unavailable` costs no
  try while another has yet to say so.
- **How `model_unavailable` is met.** A read is asked of every other
  address first, at once, and then tried again with the usual waits, so
  that a client of one address is sent to another node by whatever is
  behind it. A write, of which nothing was applied, is asked of each
  address not yet asked, once, and of none again, and fails as
  `model_unavailable` unless one of them makes it or refuses it for good.
- **A hybrid search answered by the words alone for `model_unavailable`**
  is, by a client of several addresses, first asked of each address not
  yet asked, once and at once, each for `Options::better_within` at most
  (two seconds unless set; with none, no address has time to). A client of one address gets
  the answer as before.
- An address that turns a request away is waited on for the `Retry-After`
  it gives, up to a minute. So is one that answers `unavailable` with a
  `Retry-After`, as a node does that is answering as many reads as it
  does at once: every other address is asked first, and the wait before
  any is asked a second time is no shorter than the one given.

- **A change given up after a try that may have made it says so.** Where
  its last try failed in a way that had no effect (`unavailable`, turned
  away, a conflict), the error is the new `Error::Unsettled`, holding that
  failure, and `Error::is_unknown_outcome()` is true, where it was false.
  `Error::code()`, `limit()`, `missing()`, `reason()` and `version()` answer
  as they did; a `match` on the variant has to look inside it. So
  `Tenant::drop` and `revoke_key` fail this way, where they answered
  `Ok(false)`, when a later try finds nothing to remove.

New:

- `Options::turned_away_for`, `Client::patient` and `Tenant::patient`:
  how long a request turned away (`limited`, 429) goes on being asked.
  Zero unless set: a bulk writer should set minutes. `vellev import
  weaviate` does, 15 minutes for each request (`--stall-secs`). The wait
  ends early for a write a node cannot embed, or is told its tenant is not
  served.
- `Client::times_waited()`.
- `Client::strong` and `Tenant::strong`: reads with
  `x-vellev-consistency: strong`.
- `Client::limits()`: `Ok(None)` from a node of 0.1, which has no such
  route.
- **How `not_served_here` is met**: a read as for `model_unavailable`, asked
  of every other address; a write fails at the first node to say
  it, with `Error::code()` `Some(Code::NotServedHere)`, unless a node
  asked before it could not use the model. Send writes for a tenant to
  the nodes that serve it.
- `Error::limit()`, `Error::limit_max(Bounded)`, `Error::missing()`,
  `Error::reason()`, `Error::is_model_unavailable()`.
- `Error::Api` has `wait`: how long the node said to leave it before
  asking again, if it said.
- `Options::better_within`.
- `Records::delete_if_version(id, version)`, and `Error::version()`: the
  version an object is at, when a write conditional on it was refused.
  `Stored::version` on everything read.

### Vectors as base64

A vector in a request (`vector` of an object, a change, a batch's `upsert`,
`insert` and `patch`, `nearest` and `hybrid`) may be a string of base64
holding its little-endian `f32`s, four bytes each, instead of an array of
numbers: `"AACAPw=="` is `[1.0]`. Standard alphabet, padding required. A node
reads a string without parsing a number from text: about five times fewer
instructions to read the body of a search with a 768-number vector (measured
on the path the node reads a body by), and a body under a third the size.
What a node answers is unchanged unless the request asks (below). A node of the
release before refuses the string as a bad vector, so send it only to nodes of this release;
`vellev-api` gains `wire::{encode, decode}` and the field attribute
`wire::vector`, and the field types of the request types are as they were.
The import format (`vellev import`) still takes arrays only.

The answer can be base64 too. `nearest`, `keyword`, `hybrid` and the object
list take `vector_format` (`"json"`, the default, or `"base64"`) and
`GET .../objects/{id}` takes it as a query parameter; with `vectors: true`
each object then carries `vector_base64`, one string of the bits as stored,
**instead of** `vector`. An answer that does not ask is as it was, byte for
byte. A node of the release before refuses the unknown field on a search or list
(and ignores it on a read of one object, answering the array), so a client
reads `GET /v1/limits` first: this release adds `vector_base64: true` to
it, which a node that says nothing of it does not have. In `vellev-api`:
`VectorFormat`, `ObjectQuery`, the `vector_format` field and setter of
`Nearest`, `Keyword`, `Hybrid` and `Page`, `Stored::vector_base64` and
`Stored::with_vector_base64`, `Limits::vector_base64`, and
`Stored::vector()`, which gives the vector from whichever form came (the
array if both). All of these types are `#[non_exhaustive]`, so the
additions are not breaking.

`vellev-client` sends and reads base64 when it is set to:
`Options::vector_format(VectorFormat::Base64)` (default `Json`, as before).
Its request types are unchanged (`vector: Option<Vec<f32>>`); the client
turns the `vector` of an object, a patch, a nearest or hybrid search, and
of each upsert, insert and patch of a batch, into a string as it sends it,
and adds `vector_format: "base64"` to a search or list that asks for
vectors, and to a read of one object. A property of an object called
`vector` is its owner's and is left as it is. What is read has the vector
in `Stored::vector_base64`; read it with `Stored::vector()`. Before the
first request that needs it the client asks `/v1/limits` and fails with
`Error::Unusable` where the node does not say `vector_base64`, rather than
send what a node of the release before would refuse (a search or list) or
answer with an array it did not ask for (a read of one object).
The answer is kept for the client, not for each address: upgrade every
node before setting `Base64`, and restart a client after a rollback.

### vellev-api

Breaking:

- `RestoreTo` gains `WithoutOpening`: a `match` on it needs the arm.
- `Code` and `Outcome` are `#[non_exhaustive]`: a `match` needs a wildcard
  arm. `Code` gains `ModelUnavailable`, which 0.1 read as `Unknown`; cast
  to a number, the codes there were are what they were, and
  `ModelUnavailable` is 10.
- These are `#[non_exhaustive]` and can no longer be written as struct
  literals. What a caller sends has a constructor taking what it must have,
  and a setter for each thing more:
  - `Nearest::to_vector(vector, limit)` and `Nearest::to_text(text, limit)`,
    then `.filter()`, `.oversample()`, `.vectors()`;
  - `Keyword::new(text, limit)`, then `.properties()`, `.filter()`,
    `.vectors()`;
  - `Hybrid::new(text, limit)`, then `.vector()`, `.alpha()`, `.fusion()`,
    `.properties()`, `.candidates()`, `.filter()`, `.oversample()`,
    `.vectors()`;
  - `Page::new(limit)`, then `.filter()`, `.after()`, `.vectors()`;
  - `Content::new(properties)`, then `.vector()`;
  - `Changes::new(properties)`, then `.vector()`, `.only_if()`;
  - `Batch::new(changes)`, `RestoreWindow::new(secs)`,
    `Counting::new(filter)`, `TenantPage::new(after, limit)`.

  What a node answers has a constructor taking all of it, which only a
  node, or a test standing in for one, needs: `Problem::new`,
  `Failure::new` and `Failure::from(Problem)`, `Results::found` and
  `Results::by_words`, `IssuedKey`, `TenantKey`, `TenantKeys`,
  `RestorePoint`, `RestorePoints`, `Backup`, `Backups`, `Restored`,
  `Tenants`, `Collections`, `Stored`, `Written`, `Objects`, `Counted`, each
  with `new`, and `Found::new(object)`, whose scores are then assigned. A
  pattern that takes one of these apart needs `..`.

  Their fields are public still, and can be read and assigned.
- `Problem` gains `limit`, `missing` and `reason`; `Results` gains
  `degraded_by`.
- `Restored` gains `incarnation`, and `Restored::new` takes it:
  `new(from, incarnation, position)`. `Restored::after()` is what to send
  as `x-vellev-after` to read past the restore.
- `RestoreTo` gains `Adopt(Adopt)`, with `Adopt { backup, with_keys }`:
  a `match` on `RestoreTo` needs the arm. `Code` gains `Empty` (11) and
  `Purging` (12), which 0.1 read as `Unknown`, and `NotServedHere` (13,
  status 421), which 0.1 reads as `Unknown`. `Backup` gains `lineage`
  and `cluster`, each `Option<Uuid>`, `None` from a node of 0.1.
- `Change::DeleteWhere` gains `limit: Option<u32>`, so writing the variant
  out needs the field. `Change::delete_where(collection, filter)` and
  `Change::delete_up_to(collection, filter, limit)` build it.
- `Change::Upsert`, `Change::Patch` and `Change::Delete` gain
  `only_if_version: Option<Version>`, so writing them out needs the
  field. `Change::upsert(collection, id, content)`,
  `Change::patch(collection, id, changes)`, `Change::delete(collection,
  id)` and `Change::delete_if_version(collection, id, version)` build
  them.
- `Stored::new` takes the object's `version` as a fourth argument, and
  `Stored` gains `version: Option<Version>`: `None` from a node of 0.1.
- `Problem` gains `version`.

New: `Bounded`, `Limit`, `Limits`, `Missing`, `Reason`, `Code::status()`,
`Content::only_if_version`, `Changes::only_if_version`.

Not changed, and why: `Change`, `RestoreTo` and `Consistency` stay
exhaustive, and `OnlyIf` and `Weighted` stay plain structs. A caller only
ever builds the three enums, which `#[non_exhaustive]` does not bear on,
and the only `match` on them is the node's, where an op not handled should
not build. A new op, or a new field of an op, will be a breaking change,
as `RestoreTo::Adopt` is in this release, which lands before 0.2.0 is
published.
`OnlyIf::new` and `Weighted::new` are there for whoever would rather not
write the two out.

A collection made with `"backup": false` is left out of backups, and a
restore from one does not have it (see the runbook, "Collections left out
of backups"). A backup asked for by hand may choose otherwise for itself,
and listings and restore answers name what was left out (`left_out`; in
`vellev-api`, `BackupRequest` and `Client::back_up_choosing`). It is new in
file format 3, which the cluster writes only
once a node is set to `VELLEV_MAX_FORMAT=3`; until then such a collection
is refused.

### vellev-core

Breaking:

- `Collection` gains a public field, `backup`, so a struct literal of it
  must set it: `backup: true` for what it did before.
- `ObjectError` is `#[non_exhaustive]`.
- `SchemaError` is `#[non_exhaustive]`: a `match` on it needs a wildcard
  arm. It gains `UnstoredNotEmbedded` and `UnstoredIndexed`, and later
  variants are no longer breaking.
- `Property` gains a public field, `stored`, so it can no longer be written
  as a struct literal without it: build one with `Property::new` and
  `..Property::new(..)`, or set `stored: true`.

New: `ModelFault`, itself `#[non_exhaustive]`; `Version` and
`VersionError`, with `Version::of(properties, vector)` and
`Object::version()`; `Property::unstored()`, `Collection::has_unstored()`
and `Collection::stripped()`.

A property can be embedded without its text being stored: one with
`"stored": false` (and `"filterable": false`, as a property is filterable
unless it says not) goes into its object's vector and is never read back,
logged, written to a segment or backed up. It must be one the collection
embeds, and can be neither filterable nor searchable. A schema with every
property stored is written as before, byte for byte. A patch or append
that changes what such a collection embeds must bring its vector, and a
whole object written to one is always embedded afresh.

Such a property is new in file format 2. This release reads formats 1 and
2 and writes format 1 until the cluster writes format 2, which a node
raises it to only with `VELLEV_MAX_FORMAT=2`, and refuses a schema with
an unstored property until then: upgrade every node, then raise
`VELLEV_MAX_FORMAT` on them, after which every node writes format 2 and
the release before no longer starts (see `docs/compatibility.md`, "Format
2"). Every file a writer puts is now stamped with the format it writes,
not the newest it reads, and a restore from another store refuses files
stamped newer than that.

Not changed, and why: `EmbeddingProvider`, `HttpApi`, `DataType` and
`Distance` stay exhaustive. They are stored, so a new variant of any is a
new file format and a release that says so; and they are matched in the
index and the embedders, where a variant not handled should not build.

### vellev-index

Breaking:

- `VectorIndex` has two more required methods, `estimates` and
  `unmeasured`, its `shortlist` takes five parameters where it took four,
  and it can no longer be implemented outside the crate.
- `BinaryIndex::build`, which was `build(vectors: &[(u32, &[f32])])`, is
  `build(metric: Distance, vectors: &[(u32, &[f32])])`.
- `ClusteredIndex::estimates` is no longer a method of its own: it is the
  `VectorIndex` trait's, with a new last parameter, `ties: Ties<'_>`, and
  whoever calls it must have `VectorIndex` in scope.

New: `ClusteredIndex::fit`, which says whether an index is fit for the
vectors it is given, and `Unfit`, why it is not.

New, additive: `vector::Skipped`, the rows a search skips as a byte a row
or a bit a row, with `holds`; and the methods that take it,
`BinaryIndex::{unmeasured_skipping, estimates_skipping}` and
`ClusteredIndex::{unmeasured_skipping, estimates_marked}`. The methods
taking `&[bool]` are unchanged.

New, additive: `stop::{Stop, Stopped}`, a way to ask a long build to give
up, and the builds that take one, `ClusteredIndex::build_stopping` and
`BinaryIndex::build_stopping`, which give back `Err(Stopped)` once their
`Stop` is stopped. `pool::tune` does work on the tuning pool in turn,
giving up while it waits if its `Stop` is stopped; a clustered build takes
its turn to tune through it. `build` is unchanged.

New, additive: `TextIndex`, `text::Field` and `RowIndex` implement
`PartialEq`, comparing what they hold, not the order of their maps. And for
a merge's reckoning, `TextIndex::shapes`, `text::{FieldShape, Vocabulary}`,
a sketch of how many different tokens a field holds, which two segments'
can say of the both of them, `text::VOCABULARY_OFF`, how far it can be off,
and `text::{table_bytes, last_grown_at, dictionary_bytes}`, what a field's
map and dictionary take. `RowIndex::resident` counts a value at what it is
measured to take, about 245 bytes past its text where it said about 85.

New, additive: `TextIndex::resident` and `RowIndex::resident`, about how
many bytes each index takes in memory, and `TextIndex::tokenized_resident`,
about how many its rows take tokenized all at once before they are
indexed. A merge reckons what its build holds from them.

New, additive: `pool::merge_slots(slots, threads, nice)`, pools for merges
to build on apart from the global one: `slots` pools of `threads / slots`
threads, those of slot `s` named `vellev-merge-s-N`, each run `nice` lower
than the process on Linux, made after the read, tuning and passes pools.

New, additive: `ClusteredIndex::build_stopping_on` and
`BinaryIndex::build_stopping_on`, as `build_stopping`, each parallel pass
where a `pool::Passes` says, and the rest on the calling thread, which must
be on no pool that builds. `pool::CallersPool` runs each pass on the pool
of the calling thread, as `build_stopping` does.

New, additive: `pool::thread_cpu`, the CPU time the calling thread has
spent so far, where the system says.
