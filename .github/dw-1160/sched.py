"""DW-1160: backups the node makes by itself. None is ever asked for.

Every 900 s with a claim of 660: the node refuses a claim under three times what a store request
may take (651 s), and one as long as the interval. The old image looks for tenants due every 10
minutes whatever the interval; the new one every tenth of it, at most 10 minutes.

switch: old, new on the same stores, old again, while writes go on.
full: on each version, the first backup it makes by itself of a 232,000-row tenant, every 900 s,
so that it copies everything, as the backups asked for in backupmem did.
"""
import json, os, time

from common import *
from node import *
from sample import Sampler
from clients import Clients, warm_up, searched
from memory import fetch_model, count
from sched_load import Writer, made, completed, backup_files, counted, wait_for

ROWS = 232_000
EVERY = 900
LOOK = {"old": 600, "new": 90}
# For the run's own slack, over the interval and a look.
SLACK = 60


# The size the tenant is grown to under the new image before going back: what it held when the old
# image's node died in run 51582661895.
BIG = 380_000
# Leg "alone": the old image never switched, at about the size the tenant had when its node died.
DIED_AT = 430_000
# "off": the planted fault, a node that makes no backup by itself.
PLANTED = set()


def settings():
    return {"VELLEV_BACKUPS_SCHEDULED": "false" if "off" in PLANTED else "true",
            "VELLEV_BACKUP_EVERY_SECS": str(EVERY), "VELLEV_BACKUP_CLAIM_SECS": "660"}


def load(port, mport, writer_rows, first=0):
    """Append rows up to `writer_rows` at 860 a second, then wait until no merge ends for two minutes."""
    writer = Writer(port, first, 860, rows=writer_rows - first, batch=250)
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

    def __init__(self, version, tag, first, prepare=None, **more):
        self.version, self.tag = version, tag
        self.port = start(IMAGES[version], **settings(), **more)
        self.mport = metrics_port()
        # From the start, so that a node that dies under a load leaves its samples too.
        self.sampler = Sampler(every=0.1)
        if prepare:
            prepare(self.port, self.mport)
        self.clients = Clients(self.port, tag, ["one"], 20, 1, 10)
        self.writer = Writer(self.port, first, 50)
        self.began, self.acks, self.files = time.time(), [], backup_files()
        self.backups, self.counts, self.clients_lasted = [], [], None

    def backups_made(self, many, since=None):
        """Wait for `many` more, each within the interval, a look and time to be made."""
        # A minute in, so that there is memory to compare with from before it.
        since = since or self.began + 60
        for _ in range(many):
            made_one = wait_for(self.port, self.sampler, since, EVERY + LOOK[self.version] + 300,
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
        sampled = self.sampler.covered()
        self.stop_clients()
        self.sampler.finish()
        state, bad = stop()
        self.ended = {"exit_code": state["ExitCode"], "memory_events": self.sampler.events,
                      "clients_lasted": self.clients_lasted, "sampled": sampled, "oom": state["OOMKilled"] or bool(
            self.sampler.events.get("oom_kill")), "log_errors": len(bad), "searches": searched(self.clients.path)}
        return rows

    def stop_clients(self):
        if self.clients_lasted is None:
            self.clients_lasted = self.clients.alive()
            self.clients.finish()

    def report(self):
        gaps = [round(b["done"] - a["done"]) for a, b in zip(self.backups, self.backups[1:])]
        return {"tag": self.tag, "version": self.version, "backups": self.backups, "gaps_s": gaps,
                "counts": self.counts, **self.ended}


def healthy(phase):
    """What must hold of every phase: on time, none failed, none overdue, nothing died or logged
    an error, and the load there all along."""
    late = [g for g in phase["gaps_s"] if g > EVERY + LOOK[phase["version"]] + SLACK]
    failed = [c for c in phase["counts"] if not c or c["failures"] or c["overdue"]]
    searches = phase["searches"]
    loaded = (phase["sampled"] and phase["clients_lasted"] and searches["searches"] > 0
              and searches["failed"] <= searches["searches"] / 100)
    return bool(loaded and not late and not failed and not phase["oom"] and not phase["log_errors"])


def rules_can_fail():
    """Each rule of `healthy` fails on the figures it must fail on."""
    good = {"version": "new", "gaps_s": [EVERY], "counts": [{"failures": 0, "overdue": 0}], "oom": False,
            "log_errors": 0, "sampled": True, "clients_lasted": True, "searches": {"searches": 100, "failed": 0}}
    planted = [("gaps_s", [EVERY + 200]), ("counts", [{"failures": 1, "overdue": 0}]),
               ("counts", [{"failures": 0, "overdue": 1}]), ("counts", [None]), ("oom", True), ("log_errors", 1),
               ("sampled", False), ("clients_lasted", False), ("searches", {"searches": 100, "failed": 2})]
    if not healthy(good) or any(healthy({**good, k: v}) for k, v in planted):
        raise NoResult("a rule passed what it must fail, or failed what it must pass")
    say(f"rules: all {len(planted)} planted figures fail")


def restored_whole(phase, backup, sabotage):
    """Restore `backup` and look at every row: 0..n-1 with no hole, each as written, n as far as the
    writer had got when the backup was taken."""
    known = [n for at, n in phase.acks if at <= backup["taken"]]
    later = [n for at, n in phase.acks if at >= backup["done"]]
    low, high = known[-1] - 100, (later[0] if later else phase.writer.acked.value) + 100
    # Nothing is written or searched from here: what is listed must be what the backup held.
    phase.writer.finish()
    phase.stop_clients()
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


def switch(rows, sabotage, restore=True):
    say(f"switch: old, new, old on the same stores, a backup every {EVERY} s, {rows} rows")
    services()
    small = {"VELLEV_FLUSH_ROWS": "1000"} if sabotage else {}

    def prepare(port, mport):
        warm_up(port)
        collection(port, "one", "notes")
        load(port, mport, rows)

    try:
        phase = Phase("old", "switch-old", rows, prepare, **small)
        ok = phase.backups_made(1)
        written = phase.stop()
        phases = [phase.report()]
        if sabotage and not ok:
            return {"all_made": False, "restored": None, "phases": phases}
        def grow(port, mport):
            if not sabotage:
                load(port, mport, BIG, first=written)

        phase = Phase("new", "switch-new", BIG if not sabotage else written, grow, **small)
        ok &= phase.backups_made(1)
        restored = restored_whole(phase, phase.backups[-1], sabotage) if ok and restore else None
        written = phase.stop()
        phases.append(phase.report())
        if not sabotage:  # the planted faults stop here
            # After the restore the tenant holds what the backup did: write on from there.
            phase = Phase("old", "switch-old-again", (restored and restored["rows"]) or written)
            ok &= phase.backups_made(1)
            phase.stop()
            phases.append(phase.report())
        return {"all_made": bool(ok), "restored": restored, "phases": phases}
    finally:
        clean()


def full_round(version, tag, rows=ROWS, late=EVERY - 90):
    say(f"round {tag}: {version}, the first backup by itself of {rows} rows, one every {EVERY} s")
    services()
    try:
        port = start(IMAGES[version], **settings())
        warm_up(port)
        collection(port, "one", "notes")
        # A first backup of next to nothing starts the tenant's clock.
        first = Writer(port, 0, 100, rows=50)
        first.job.join(120)
        began = time.time()
        while not completed():
            if time.time() - began > LOOK[version] + 100:
                raise RuntimeError("no first backup of a new tenant")
            time.sleep(2)
        first_done = completed()[-1][1]
        stop()
        def prepare(port, mport):
            # Rows 0..ROWS, then settled.
            load(port, mport, rows)
            # A minute of memory is needed from before it.
            if time.time() > first_done + late:
                raise NoResult("the backup fell due before the load had settled")

        phase = Phase(version, tag, rows, prepare)
        ok = phase.backups_made(1, since=first_done + EVERY / 2)
        phase.stop()
        out = phase.report()
        out["made"] = ok
        say("ROUND", json.dumps(out))
        return out
    finally:
        clean()


def sched(leg, sabotage):
    rules_can_fail()
    fetch_model()
    if sabotage == "off":
        PLANTED.add("off")
    if sabotage in ("kill", "oom"):
        Now.plant = sabotage
    if leg in ("switch", "back"):
        r = switch(3_000 if sabotage else ROWS, sabotage, restore=leg == "switch")
        ok = r["all_made"] and all(map(healthy, r["phases"])) and (
            leg == "back" or r["restored"] and r["restored"]["whole"])
        return ("pass" if ok else "fail"), r
    if leg == "alone":
        # The old image looks every 10 minutes: after a first backup at one look, the next one due
        # is found two looks later, 1200 s on.
        r = full_round("old", "alone-old", DIED_AT, late=EVERY + LOOK["old"] - 390)
        return ("pass" if r["made"] and healthy(r) else "fail"), r
    pairs = [int(os.environ["ROUND"])] if os.environ.get("ROUND") else [1, 2, 3]
    rounds = [full_round(v, f"full-{n}-{v}") for n in pairs for v in ("old", "new")]
    new = [r for r in rounds if r["version"] == "new"]
    if not all(r["made"] and r["sampled"] and r["clients_lasted"] for r in rounds):
        return ("fail" if not all(r["made"] for r in new) else "no result"), rounds
    # A full copy, or it is not to be compared with the backups asked for.
    copied = [r["backups"][0].get("copied_mib", 0) for r in rounds]
    if min(copied) < 500:
        return "no result", {"copied_mib": copied, "rounds": rounds}
    adds = {v: [r["backups"][0]["adds_mib"] for r in rounds if r["version"] == v] for v in ("old", "new")}
    say("why:", f"added MiB {adds}; new must add 128 or less each time")
    ok = all(map(healthy, new)) and max(adds["new"]) <= 128
    return ("pass" if ok else "fail"), {"adds_mib": adds, "rounds": rounds}
