"""confirm.py DIR: DIR holds one directory per job, each with its *.out files.
A case is CONFIRMED only when at least 3 data sets, built from different seeds,
each gave at least 10 copies of the fix, and every copy of the fix PASSED."""
import collections, pathlib, re, sys

cases = collections.defaultdict(lambda: collections.defaultdict(list))
for out in pathlib.Path(sys.argv[1]).rglob("*.out"):
    case = seed = None
    for line in out.read_text(errors="replace").splitlines():
        if said := re.match(r"SET case=(.*) seed=(\d+)$", line):
            case, seed = said[1], said[2]
        elif said := re.match(r"COPY P-FIRST-\d+: (PASS|UNSETTLED|FAIL) ", line):
            cases[case][seed].append(said[1])
for case, sets in sorted(cases.items(), key=str):
    every = [got for copies in sets.values() for got in copies]
    full = sum(len(copies) >= 10 for copies in sets.values())
    confirmed = full >= 3 and set(every) == {"PASS"}
    print(f"{'CONFIRMED' if confirmed else 'NOT CONFIRMED'} {case}: {full} data sets of 10 or more; "
          f"{every.count('PASS')} passed, {every.count('UNSETTLED')} unsettled, {every.count('FAIL')} failed")
if not cases:
    print("NOT CONFIRMED: no copy was found")
