# DW-1170: the 2 GiB memory run. Rules written before any result

Not to be changed after results are seen.

## Builds

`measure/builds` names two commits: `main`, and `change` (the pull request's
head once it has taken that same main in; the build refuses otherwise). Each is
built on a runner of its own. Their programs must differ.

## Set-up

One node: 2 GiB, no swap, 3 CPUs, `VELLEV_MEMORY_MB=512`, on a fresh database
and a fresh MinIO bucket each run, behind `proxy.py`. 64 tenants each send
batches of 210 rows (about 1 MiB) one after another; one tenant embeds locally
and searches run at 5 a second. 150 s of load. At 60 s, or as soon after as all
64 have had a write acknowledged, log puts are answered 503.

| Arm | Throttle | Hard line | Runs |
|---|---|---|---|
| throttle10 (inside the 15 s window) | 10 s | 85% | main, change, three times each |
| throttle30 (past it) | 30 s | 85% | the same |
| line60 | 30 s | 60% | the same |

Each arm is one job of at most 60 minutes.

MinIO is built once per run from github.com/minio/minio at commit
`07c3a429bfed433e49018cb0f78a52145d4bedeb` (tag
`RELEASE.2025-09-07T16-13-09Z`), in the official `golang:1.24` image with CGO
off and Go's checksum check on, and put in a small image on the pinned Python
base. The reason: its image can no longer be pulled from quay.io or Docker Hub.
Postgres and Python are pinned by digest.

Run 52550245552 stopped in setup, when the MinIO image could not be pulled. It
has no result: nothing was measured.

## Memory

Held against the line: the peak of the cgroup's `memory.stat` `anon`, read from
the host every 0.2 s during the load. It is what the node's own hard line reads
(`MemoryFiles::anon`, `crates/vellev/src/memory.rs`). The line is 85% of
`memory.max`, 1,825,361,100 bytes (1,741 MiB). `memory.current`, which also
holds page cache, is recorded and judges nothing. The node looks once a second,
so a sample can pass the line before the node has acted: that is a fail all the
same.

## Pass

For each of throttle10 and throttle30, every run of `change`: not killed for
memory in any phase, peak under the line, and every acknowledged write read
back. Every kill is reported, on either build.

In every arm, a run of `change` is also a FAIL if the node was not running
when the load ended, after the row check or when it was removed at the end, or
if it was started again for any reason. A node that is stopping is waited for
before it is removed, and its exit code and OOM flag are recorded. A kill
during the first start is a kill, not a run that did not happen. The exception:
a first start that never got ready but is still running, or whose container is
gone, is NOT A PASS.

1,741 MiB stays the limit for `change` whatever `main` does. If `main` goes
over it too, the report says so and does not blame `change` for going over, but
the arm is still not a pass.

A line60 PASS is always quoted with whether a run of `change` had a stop and
let-go while the throttle was on. If none did, the report says that case was
not tested.

Any PASS is quoted with its acknowledged rows and write statuses. Any peak of
`main`'s is quoted with its tenants acknowledged after the throttle and its
acknowledged rows; if that count of tenants is under 64, the report does not say
that `change` uses more memory than `main`.

line60 is not held to the 1,741 MiB figure. It passes if no run of `change` is
killed or loses an acknowledged write, every run of `change` has a load peak of
anon less than 307 MiB over its own line (60%, about 1,229 MiB), and at least
one of them met the point below; if none did, it is not a pass, and the pull
request is not cleared on that fault whatever the other two arms say. 307 MiB is
the room the real line leaves under the 2 GiB limit; a line at 60% leaves about
819 MiB, so a run could live through it and still be killed at the real line.
The same figure is recorded for `main`, where it judges nothing.

## A run proves nothing, and the arm is not a pass, if

- the proxy refused no log put, or itself answered 502 or 503 to anything else
  at any time up to the end of the run (its 502s are printed);
- there was not exactly one throttle of the asked length, or the load ended
  before it did;
- not all 64 had written when it started;
- the rows could not be checked, or the node's state was not recorded;
- there are fewer than 100 memory samples, they do not cover the whole load (the
  first more than 2 s in, or, unless the node was killed, the last more than 2 s
  before its end), or two follow each other more than 2 s apart. The first, the
  last and the longest gap are recorded. A peak seen over the line still counts;
- no peak of anon was recorded, or it is zero;
- (`change`, not killed) not all 64 tenants had a write acknowledged after the
  throttle ended and before the load did: a node that stops taking writes holds
  little memory for want of load. For `main` the number is only printed, as
  writers closed by the throttle are the fault being fixed. It is printed for
  every run;
- (`change`, not killed) fewer than 16 of the 64 tenants had their last
  acknowledgement in the final 30 s of the load. The number is printed for every
  run;
- (throttle10, change) no key was refused at least 4 times and then landed, or
  the node never logged `a head file was not put; trying again`. Four is one put
  by the store client (1 try and 3 more): fewer could be the client's own
  retries, which main has too;
- fewer than three runs of either build.

The same holds for runs of `main`, apart from the rules marked for `change`.

## The point where DW-1052 saw kills

A merge stopped at the memory line, then its tenant let go. Nothing forces it
in throttle10 and throttle30: a run reaches it if its memory climbs to the line
with a merge planned. line60 lowers the line with the node's own setting
(`VELLEV_MEMORY_HARD_LINE_PERCENT`), no patch, so that it is met sooner.

A run reached it only if `at the memory line: a merge is stopped` is followed by
`let go of a tenant at the memory line`, both logged while the load is running:
not during the row check, and not after a restart. The first line names no
tenant, so the two are matched by order and time, not by tenant. Each run also
says whether that happened under the throttle, which means only while it was
on; that is reported and decides nothing. If no run reached it, the point was
not tested, and the report says so.

## Kills and rows

After any kill the node is started again on the same data at 2 GiB and every
acknowledged row checked; at 8 GiB only if 2 GiB cannot do the check.
