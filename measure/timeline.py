"""timeline.py DIR NAME...: each run's memory events and loads, on the load's clock.

For every let-go at the line: when that tenant's next load began and ended, the
highest anonymous memory in the 15 s after, and when anonymous memory last began
to climb before it. All times are seconds since the load started.
"""
import datetime, json, sys

MARKS = ("let go of a tenant", "a merge is stopped", "diag:", "opening again")
M = 1 << 20
ROWS_HELD, WRITERS = 'tenants_resident_bytes{by="rows"}', 'tenants_open{kind="writer"}'


def at(stamp):
    return datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()


def events(path, began):
    for line in open(path):
        try:
            row = json.loads(line)
        except ValueError:
            continue
        message = row.get("fields", {}).get("message", "")
        if any(mark in message for mark in MARKS):
            yield at(row["timestamp"]) - began, message, row["fields"].get("tenant", ""), row["fields"]


directory = sys.argv[1]
for name in sys.argv[2:]:
    run = json.load(open(f"{directory}/{name}.json"))
    began, cgroup, samples = run["began"], run["cgroup"], run["samples"]
    seen = list(events(f"{directory}/{name}.node.log", began))
    last = cgroup[-1]
    print(f"=== {name}: {len(cgroup)} cgroup and {len(samples)} node samples; last at {last['t']:.1f}s anon {last['cg_anon'] // M} MiB; "
          f"peak anon {max(r['cg_anon'] for r in cgroup) // M} MiB")
    for t, message, tenant, fields in seen:
        print(f"  {t:8.2f} {message} {tenant} {fields.get('anon', '')}")
    for t, message, tenant, _ in seen:
        if message != "let go of a tenant at the memory line":
            continue
        later = [(u, m) for u, m, who, _ in seen if u > t and who == tenant and m.startswith("diag:")]
        after = [r for r in cgroup if t <= r["t"] <= t + 15]
        top = max(after, key=lambda r: r["cg_anon"]) if after else None
        before = [r for r in cgroup if t - 15 <= r["t"] <= t]
        low = min(before, key=lambda r: r["cg_anon"]) if before else None
        print(f"  LETGO {tenant} at {t:.2f}: next load " + (", ".join(f"{m[6:]} +{u - t:.2f}s" for u, m in later[:2]) or "none")
              + (f"; highest anon in 15 s {top['cg_anon'] // M} MiB at +{top['t'] - t:.2f}s" if top else "; no sample after")
              + (f"; lowest anon in the 15 s before {low['cg_anon'] // M} MiB at {low['t'] - t:+.2f}s" if low else ""))
        print("      t(rel)  anon  file | allocated resident resident-allocated rows open_writers")
        for r in [r for r in cgroup if t - 4 <= r["t"] <= t + 6][::2]:
            near = min(samples, key=lambda s: abs(s["at"] - r["at"]))
            alloc, resident = near.get("allocator_allocated_bytes", 0), near.get("allocator_resident_bytes", 0)
            print(f"      {r['t'] - t:+6.2f} {r['cg_anon'] // M:5} {r['cg_file'] // M:5} | {int(alloc) // M:9} {int(resident) // M:8} "
                  f"{int(resident - alloc) // M:18} {int(near.get(ROWS_HELD, 0)) // M:4} {int(near.get(WRITERS, 0))}")
