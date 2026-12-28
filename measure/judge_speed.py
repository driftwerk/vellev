"""The speed verdict for DW-1052. Fixed before the first run; not to be changed
after results are seen.

For each load (production, steady), three runs of the old build and three of the
new, alternating on one runner. Measures: write p50 and p99, search p50 and p99,
and rows acknowledged a second.

  old build's spread = highest minus lowest of its three runs, per measure
  allowance          = the smaller of that spread and 10% of the old median
  latency passes     if median(new) <= median(old) + allowance
  rows a second      if median(new) >= median(old) - allowance

The new build also fails on any refusal (a write, search or embedding answered
other than 200), a tenant short of its planned rows, or a run that failed its
row check. If an old run failed or fell short, or any run is absent, there is no
result.

judge_speed.py LOAD DIR      DIR holds old-N.sum.json, old-N.rc and the same for new.
judge_speed.py self-test
"""
import json, os, statistics, sys

MEASURES = {"write_p50": -1, "write_p99": -1, "search_p50": -1, "search_p99": -1, "rows_per_s": 1}


def complete(run):
    s = run["summary"]
    return run["rc"] == 0 and all(n >= s["planned_per_tenant"] for n in s["rows_per_tenant"].values())


def refusals(run):
    return {k: {c: n for c, n in v.items() if c != "200"} for k, v in run["summary"]["statuses"].items()
            if any(c != "200" for c in v)}


def judge(old, new):
    """(verdict, lines). A run is {"rc": int, "summary": dict} or None."""
    if len(old) != 3 or len(new) != 3 or not all(old) or not all(new):
        return "NO RESULT", ["a run is absent"]
    lines = []
    for arm, runs in (("old", old), ("new", new)):
        for i, run in enumerate(runs, 1):
            lines.append(f"{arm} {i}: rc={run['rc']} rows={run['summary']['rows_per_tenant']} refusals={refusals(run) or 'none'}")
    if not all(complete(r) for r in old):
        return "NO RESULT", lines + ["an old run failed or fell short"]
    failed = [f"new {i}: failed, short of its rows, or refused" for i, r in enumerate(new, 1)
              if not complete(r) or refusals(r)]
    for measure, better in MEASURES.items():
        was = [r["summary"][measure] for r in old]
        now = [r["summary"][measure] for r in new]
        if None in was or None in now:
            return "NO RESULT", lines + [f"{measure} was not measured"]
        middle = statistics.median(was)
        allowance = min(max(was) - min(was), 0.10 * middle)
        limit = middle + allowance if better < 0 else middle - allowance
        got = statistics.median(now)
        ok = got <= limit if better < 0 else got >= limit
        lines.append(f"{measure}: old {[round(x, 4) for x in was]} new {[round(x, 4) for x in now]} "
                     f"new median {got:.4f} limit {limit:.4f} {'ok' if ok else 'SLOWER'}")
        if not ok:
            failed.append(f"{measure} slower")
    return ("FAIL" if failed else "PASS"), lines + failed


def self_test():
    def run(p50=1.0, rate=100.0, rows=10, rc=0, status="200"):
        return {"rc": rc, "summary": {"planned_per_tenant": 10, "rows_per_tenant": {"t1": rows}, "statuses": {"write": {status: 1}},
                                      "write_p50": p50, "write_p99": p50, "search_p50": p50, "search_p99": p50, "rows_per_s": rate}}
    old = [run(1.00), run(1.04), run(1.02)]
    cases = [
        ("PASS", old, [run(1.03), run(1.04), run(1.02)]),
        ("FAIL", old, [run(1.07), run(1.07), run(1.07)]),          # past the spread
        ("FAIL", [run(1.0), run(1.5), run(1.2)], [run(1.33)] * 3),  # past 10%, within the spread
        ("FAIL", old, [run(1.0, rate=90)] * 3),
        ("FAIL", old, [run(1.0, status="507"), run(1.0), run(1.0)]),
        ("FAIL", old, [run(1.0, rows=9), run(1.0), run(1.0)]),
        ("NO RESULT", [run(1.0, rc=1), run(1.0), run(1.0)], old),
        ("NO RESULT", old, [run(1.0), run(1.0), None]),
    ]
    for n, (wanted, a, b) in enumerate(cases):
        got = judge(a, b)[0]
        assert got == wanted, (n, got, wanted)
    print("judge self-test ok")


def load(directory, arm, i):
    try:
        with open(os.path.join(directory, f"{arm}-{i}.sum.json")) as f:
            summary = json.load(f)
        with open(os.path.join(directory, f"{arm}-{i}.rc")) as f:
            return {"rc": int(f.read()), "summary": summary}
    except (OSError, ValueError):
        return None


if __name__ == "__main__":
    if sys.argv[1] == "self-test":
        self_test()
    else:
        verdict, lines = judge(*([load(sys.argv[2], arm, i) for i in (1, 2, 3)] for arm in ("old", "new")))
        print("\n".join(lines))
        print(f"SPEED {sys.argv[1]} {verdict}")
        sys.exit(0 if verdict == "PASS" else 1)
