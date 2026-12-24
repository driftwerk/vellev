"""DW-1160: backups the node makes by itself. None is ever asked for.

switch: old, new on the same stores, old again, every 300 s, while writes go on.
full: on each version, the first backup it makes by itself of a 232,000-row tenant, every 900 s,
so that it copies everything, as the backups asked for in backupmem did.
"""
import json, time

from common import *
from node import *
from sample import Sampler
from clients import Clients, warm_up, searched
from memory import fetch_model, count
from sched_load import Writer, made, completed, backup_files, counted, wait_for

ROWS = 232_000
# Looks are a tenth of the interval apart, at least 30 s; 30 s more for the run's own slack.
SLACK = 30


# "off": the planted fault, a node that makes no backup by itself.
PLANTED = set()


def settings(every):
    return {"VELLEV_BACKUPS_SCHEDULED": "false" if "off" in PLANTED else "true", "VELLEV_BACKUP_EVERY_SECS": str(every),
            "VELLEV_BACKUP_CLAIM_SECS": "60"}


def load(port, mport, writer_rows):
    """Append up to `writer_rows` rows at 860 a second, then wait until no merge ends for two minutes."""
    writer = Writer(port, 0, 860, rows=writer_rows, batch=250)
    while writer.job.is_alive():
        if not running():
            raise RuntimeError("the node died under the load")
        time.sleep(1)
    if writer.finish() != writer_rows:
        raise NoResult("the load stopped short")
    seen, since, began = None, time.time(), time.time()
    while seen is None or time.time() - since < 120:
        if time.time() - began > 900 or not running():
            raise NoResult("merges never settled")
        text = metrics(mport)
        if text and merges(text) != seen:
            seen, since = merges(text), time.time()
        time.sleep(5)


class Phase:
    """One node on the stores as they are, with its sampler, searches and a trickle of writes."""

    def __init__(self, version, tag, every, first, prepare=None, **more):
        self.version, self.tag = version, tag
        self.port = start(IMAGES[version], **settings(every), **more)
        self.mport = metrics_port()
        if prepare:
            prepare(self.port, self.mport)
        self.sampler = Sampler(every=0.1)
        self.clients = Clients(self.port, tag, ["one"], 20, 1, 10)
        self.writer = Writer(self.port, first, 50)
        self.began, self.acks, self.files = time.time(), [], backup_files()
        self.backups, self.counts = [], []

    def backups_made(self, many, every, since=None):
        """Wait for `many` more, each within the interval, a look and the slack of the one before."""
        # A minute in, so that there is memory to compare with from before it.
        since = since or self.began + 60
        for _ in range(many):
            made_one = wait_for(self.port, self.sampler, since, every + max(every // 10, 30) + 300,
                                self.writer, self.acks, self.files)
            if not made_one:
                say(f"  {self.tag}: NO BACKUP BY ITSELF in time")
                return False
            self.backups.append(made_one)
            self.counts.append(counted(self.mport))
            say(f"  {self.tag}: backup {json.dumps(made_one)} counts={self.counts[-1]}")
            since = made_one["taken"]
        return True

    def stop(self):
        rows = self.writer.finish()
        alive, sampled = self.clients.alive(), self.sampler.covered()
        self.clients.finish()
        self.sampler.finish()
        state, bad = stop()
        self.ended = {"clients_lasted": alive, "sampled": sampled, "oom": state["OOMKilled"] or bool(
            self.sampler.events.get("oom_kill")), "log_errors": len(bad), "searches": searched(self.clients.path)}
        return rows

    def report(self):
        gaps = [round(b["done"] - a["done"]) for a, b in zip(self.backups, self.backups[1:])]
        return {"tag": self.tag, "version": self.version, "backups": self.backups, "gaps_s": gaps,
                "counts": self.counts, **self.ended}


def healthy(phase, every):
    """What must hold of every phase: on time, none failed, none overdue, nothing died or logged an error."""
    late = [g for g in phase["gaps_s"] if g > every + max(every // 10, 30) + SLACK]
    failed = [c for c in phase["counts"] if not c or c["failures"] or c["overdue"]]
    return not late and not failed and not phase["oom"] and not phase["log_errors"]


def restored_whole(phase, backup, sabotage):
    """Restore `backup` and look at every row: 0..n-1 with no hole, each as written, n as far as the
    writer had got when the backup was taken."""
    known = [n for at, n in phase.acks if at <= backup["taken"]]
    later = [n for at, n in phase.acks if at >= backup["done"]]
    low, high = known[-1] - 100, (later[0] if later else phase.writer.acked.value) + 100
    # Nothing is written from here: what is listed must be what the backup held.
    phase.writer.finish()
    try:
        ask(phase.port, "POST", "/v1/tenants/one/restore", {"backup": backup["id"]}, timeout=900)
    except (RuntimeError, OSError) as error:
        say(f"  restore failed: {error!r}")
        return {"backup": backup["id"], "whole": False, "rows": None, "error": repr(error)[:400]}
    if sabotage:
        ask(phase.port, "DELETE", f"/v1/tenants/one/collections/notes/objects/{oid(1000)}")
        say("SABOTAGE: one row deleted before the comparison")
    path, after, seen, wrong = "/v1/tenants/one/collections/notes", None, set(), 0
    while True:
        page = ask(phase.port, "POST", f"{path}/list",
                   {"limit": 500, "vectors": True, **({"after": after} if after else {})})["objects"]
        for row in page:
            n = int(row["id"].replace("-", ""), 16) - 1
            seen.add(n)
            want = made(n)
            vec = row.get("vector") or []
            if row["properties"].get("text") != words(n) or len(vec) != 768 or any(
                    abs(a - b) > 1e-3 for a, b in zip(vec, want)):
                wrong += 1
        if len(page) < 500:
            break
        after = page[-1]["id"]
    missing = (max(seen) + 1 - len(seen)) if seen else 0
    out = {"backup": backup["id"], "rows": len(seen), "count": count(phase.port, "one"),
           "missing": missing, "changed": wrong, "rows_expected_between": [low, high]}
    out["whole"] = bool(seen) and not missing and not wrong and low <= len(seen) <= high
    say(f"  restored: rows={len(seen)} missing={missing} changed={wrong} expected between {low} and {high}")
    return out


def switch(rows, sabotage):
    every = 300
    say(f"switch: old, new, old on the same stores, a backup every {every} s, {rows} rows")
    services()
    small = {"VELLEV_FLUSH_ROWS": "1000"} if sabotage else {}

    def prepare(port, mport):
        warm_up(port)
        collection(port, "one", "notes")
        load(port, mport, rows)

    try:
        phase = Phase("old", "switch-old", every, rows, prepare, **small)
        ok = phase.backups_made(1, every)
        written = phase.stop()
        phases = [phase.report()]
        if sabotage and not ok:
            return {"all_made": False, "restored": None, "phases": phases}
        phase = Phase("new", "switch-new", every, written, **small)
        ok &= phase.backups_made(3 if not sabotage else 1, every)
        restored = restored_whole(phase, phase.backups[-1], sabotage) if ok else None
        written = phase.stop()
        phases.append(phase.report())
        if not sabotage:  # the planted faults stop here
            # After the restore the tenant holds what the backup did: write on from there.
            phase = Phase("old", "switch-old-again", every,
                          (restored and restored["rows"]) or written)
            ok &= phase.backups_made(1, every)
            phase.stop()
            phases.append(phase.report())
        return {"all_made": bool(ok), "restored": restored, "phases": phases}
    finally:
        clean()


def full_round(version, tag):
    every = 900
    say(f"round {tag}: {version}, the first backup by itself of {ROWS} rows, one every {every} s")
    services()
    try:
        port = start(IMAGES[version], **settings(every))
        warm_up(port)
        collection(port, "one", "notes")
        # A first backup of next to nothing starts the tenant's clock.
        first = Writer(port, 0, 100, rows=50)
        first.job.join(120)
        began = time.time()
        while not completed():
            if time.time() - began > 200:
                raise RuntimeError("no first backup of a new tenant")
            time.sleep(2)
        first_done = completed()[-1][1]
        stop()
        def prepare(port, mport):
            # Rows 0..ROWS, then settled.
            load(port, mport, ROWS)
            if time.time() > first_done + every:
                raise NoResult("the backup fell due before the load had settled")

        phase = Phase(version, tag, every, ROWS, prepare)
        ok = phase.backups_made(1, every, since=first_done + every / 2)
        phase.stop()
        out = phase.report()
        out["made"] = ok
        say("ROUND", json.dumps(out))
        return out
    finally:
        clean()


def sched(leg, sabotage):
    fetch_model()
    if sabotage == "off":
        PLANTED.add("off")
    if leg == "switch":
        r = switch(3_000 if sabotage else ROWS, sabotage)
        ok = r["all_made"] and r["restored"] and r["restored"]["whole"] and all(healthy(p, 300) for p in r["phases"])
        return ("pass" if ok else "fail"), r
    rounds = [full_round(v, f"full-{n}-{v}") for n in (1, 2, 3) for v in ("old", "new")]
    new = [r for r in rounds if r["version"] == "new"]
    if not all(r["made"] and r["sampled"] and r["clients_lasted"] for r in rounds):
        return ("fail" if not all(r["made"] for r in new) else "no result"), rounds
    adds = {v: [r["backups"][0]["adds_mib"] for r in rounds if r["version"] == v] for v in ("old", "new")}
    say("why:", f"added MiB {adds}; new must add 128 or less each time")
    ok = all(healthy(r, 900) for r in new) and max(adds["new"]) <= 128
    return ("pass" if ok else "fail"), {"adds_mib": adds, "rounds": rounds}
