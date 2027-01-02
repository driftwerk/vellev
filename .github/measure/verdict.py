"""The pass rules of the measurement, fixed before it ran."""

import pathlib
import re
import statistics
import sys

results = pathlib.Path(sys.argv[2])
bad = []


def said(arm, pattern):
    found = []
    for path in sorted(results.glob(f"{arm}-*.log")):
        found += re.findall(pattern, path.read_text(), re.M)
    return found


def verdict(name, ratio, control, limit, passes):
    if abs(control - 1) > limit:
        outcome = "CAN'T TELL"
    else:
        outcome = "PASS" if passes else "FAIL"
    if outcome != "PASS":
        bad.append(name)
    print(f"{outcome}: {name}: head/main {ratio:.3f}, main/main {control:.3f}")


def memory():
    measured = {}
    for arm in ("old", "new", "control"):
        for what, rows, peak, reckoned in said(arm, r"MEASURE (\S+) (\d+) (\d+) (\d+)"):
            measured[arm, what, int(rows)] = int(peak), int(reckoned)
    keys = sorted({(what, rows) for _, what, rows in measured})
    if len(keys) != 9 or len(measured) != 27:
        sys.exit(f"{len(measured)} figures of 27")
    print("what rows | main peak reckoned | head peak reckoned | control peak | head reckoned/peak")
    for what, rows in keys:
        old, new = measured["old", what, rows], measured["new", what, rows]
        again = measured["control", what, rows][0]
        print(f"{what} {rows} | {old[0]} {old[1]} | {new[0]} {new[1]} | {again} | {new[1] / new[0]:.2f}")
    for what, rows in keys:
        old = measured["old", what, rows][0]
        new = measured["new", what, rows][0]
        control = measured["control", what, rows][0] / old
        print(f"{'PASS' if new <= old else 'FAIL'}: no rise: {what} {rows}: head/main {new / old:.3f}, main/main {control:.3f}")
        if new > old:
            bad.append(f"rise {what} {rows}")
        if what.startswith("merge") and rows == 200_000:
            verdict(f"falls 5%: {what} {rows}", new / old, control, 0.05, new <= 0.95 * old)


def skewed():
    measured = {}
    for arm in ("old", "new"):
        pattern = r"SKEW (\S+) (\d+) (\d+) (\d+) (\d+) (\d+)"
        for what, rows, held, reckoned, file, longest in said(arm, pattern):
            measured[arm, what, int(rows)] = int(held), int(reckoned), int(file), int(longest)
    if len(measured) != 8:
        sys.exit(f"{len(measured)} skewed figures of 8")
    print("skewed | arm | file | longest column | peak | reckoned | reckoned/peak - 1")
    # The encoding's is a figure: its rule is that it holds the frame and its
    # longest column at most, which the Checks job runs.
    for (arm, what, rows), (held, reckoned, file, longest) in sorted(measured.items()):
        print(f"{what} {rows} | {arm} | {file} | {longest} | {held} | {reckoned} | {reckoned / held - 1:+.2f}")
    for (arm, what, rows), (held, reckoned, file, _) in sorted(measured.items()):
        if arm != "new" or what != "merge":
            continue
        off = reckoned / held - 1
        passes = abs(off) <= 0.3 and file > 0
        print(f"{'PASS' if passes else 'FAIL'}: reckoned within 30%: skewed {what} {rows}: {off:+.2f}")
        if not passes:
            bad.append(f"skewed {what} {rows}")


def time():
    def median(arm, pattern):
        found = [float(value) for value in said(arm, pattern)]
        if len(found) != 5:
            sys.exit(f"{arm}: {len(found)} rounds of 5 for {pattern}")
        return statistics.median(found)

    def ratios(pattern):
        old = median("old", pattern)
        return median("new", pattern) / old, median("control", pattern) / old

    for what in ("segment", "large-log"):
        ratio, control = ratios(rf"TIME {what} (\d+)")
        verdict(f"{what} encode no more than 25% slower", ratio, control, 0.25, ratio <= 1.25)
    ratio, control = ratios(r"TIME one-row-log (\d+)")
    print(f"figure: one-row log encode: head/main {ratio:.3f}, main/main {control:.3f}")
    ratio, control = ratios(r"ONEROW bulk import: .* (\d+) objects/s")
    verdict("one-row commits a second within 3%", ratio, control, 0.03, ratio >= 0.97)
    ratio, control = ratios(r"BATCHED bulk import: .* (\d+) objects/s")
    print(f"figure: objects a second in batches of 1000: head/main {ratio:.3f}, main/main {control:.3f}")


{"memory": lambda: (memory(), skewed()), "time": time}[sys.argv[1]]()
print("not passed:", bad or "none")
sys.exit(1 if bad else 0)
