"""DW-1160: the steady load, with Postgres itself logging every statement over 500 ms."""
import glob, json, re

import common
from common import *
from memory import fetch_model, memory_round

PG = ["log_min_duration_statement=500", "log_lock_waits=on"]
LOGGED = re.compile(r"^(\S+ \S+) \S+ \[\d+\] LOG:  duration: ([\d.]+) ms  (?:statement|(?:execute|parse|bind) [^:]*): (.*(?:\n\t.*)*)", re.M)


def kind(statement):
    text = " ".join(statement.split())
    if "pg_sleep" in text:
        return "control"
    if text.startswith("UPDATE vellev.partitions SET lease_expires_at"):
        return "lease renewal"
    return text[:60]


def statements(path):
    with open(path) as f:
        return [(when, float(ms), kind(sql)) for when, ms, sql in LOGGED.findall(f.read())]


def node_warnings(text):
    found = []
    for line in text.splitlines():
        if '"slow statement' in line:
            fields = json.loads(line)["fields"]
            found.append((round(1000 * fields.get("elapsed_secs", 0)), kind(fields.get("summary", ""))))
    return found


def slow_round(n, version):
    node_log = Now.out.replace(".txt", ".node.log")
    before = os.path.getsize(node_log) if os.path.exists(node_log) else 0
    result = memory_round(version, "steady", f"slowsql-{n}-{version}")
    logged = statements(Now.out.replace(".txt", f".pg{Now.count}.log"))
    if not any(k == "control" for *_, k in logged):
        raise NoResult("Postgres's log doesn't show the statement known to be slow")
    logged = [s for s in logged if s[2] != "control"]
    with open(node_log) as f:
        f.seek(before)
        warned = node_warnings(f.read())
    renewals = [ms for _, ms, k in logged if k == "lease renewal"]
    by_kind = {}
    for _, ms, k in logged:
        count, longest = by_kind.get(k, (0, 0))
        by_kind[k] = (count + 1, max(longest, ms))
    out = {"tag": result["tag"], "version": version, "finished": result["finished"], "killed": result["killed"],
           "postgres_over_500ms": len(logged), "postgres_longest_ms": max((s[1] for s in logged), default=0),
           "lease_renewals_over_500ms": len(renewals), "longest_lease_renewal_ms": max(renewals, default=0),
           "by_statement": by_kind, "node_warnings": warned}
    say("SLOW", json.dumps(out))
    return out


def slowsql():
    fetch_model()
    common.PG_ARGS.extend(PG)
    rounds = [slow_round(n, v) for n in (1, 2, 3) for v in ("old", "new")]
    # A measurement, not a pass mark: it is read, round by round.
    ok = all(r["finished"] and not r["killed"] for r in rounds)
    return ("pass" if ok else "no result"), rounds
