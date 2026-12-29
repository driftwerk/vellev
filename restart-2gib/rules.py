"""The fixed rules of the three tests, and their reading of a run's logs.

rules.py DIRECTORY    (the run's job logs, *.log)

Each start, or pair, the harness read is one "JUDGE {...}" line. What has no line
was not read: it counts as no result.
"""
import json
import pathlib
import re
import sys

RESTART_STARTS = [(job, start) for job in (1, 2, 3, 4) for start in (1, 2, 3)]

# A: drain.
APART = 0.5  # seconds: readings further apart than this are no result
LONGEST = 5.0  # a drain over this, or none: the hold does not work
SHORT, SHORT_LIMIT = 2.0, 5.0

# C: write speed.
SPEED_JOBS, PAIRS, SLOWDOWN = (1, 2), 12, 1.10
# With 12 sorted figures, these two hold the median between them (about 96 %).
LOW, HIGH = 2, 9


def drain_start(stop_at, samples, watch_ended, died):
    """One start's drain: ("time", seconds), ("over", seconds so far),
    ("never", None) or ("no result", why).

    `stop_at` is when the node first logged "a merge is stopped", `samples` the
    (time, bytes) read, `watch_ended` when the watch after b's load did."""
    if stop_at is None:
        return "no result", "no stop logged"
    late = [at - stop_at for at, held in samples if held and at - stop_at > LONGEST]
    if late:  # whatever else is missing
        return "over", late[-1]
    if died:
        return "no result", "the node did not stay up"
    if not samples or samples[0][0] > stop_at or samples[-1][0] < watch_ended - APART:
        return "no result", "the readings do not cover the stop and the watch"
    if any(b[0] - a[0] > APART for a, b in zip(samples, samples[1:])):
        return "no result", f"readings more than {APART} s apart"
    after = [(at, held) for at, held in samples if at >= stop_at]
    if not after or after[-1][1]:
        return "never", None
    held = [i for i, (_, value) in enumerate(after) if value]
    return "time", after[held[-1] + 1 if held else 0][0] - stop_at


def drain_verdict(starts):
    """`starts` maps (job, start) to what `drain_start` gave."""
    got = [starts.get(key, ("no result", "no line")) for key in RESTART_STARTS]
    if any(kind in ("over", "never") or (kind == "time" and value > LONGEST) for kind, value in got):
        return "the hold does not work: back to paper"
    if any(kind == "no result" for kind, _ in got):
        return "no result"
    longest = max(value for _, value in got)
    limit = SHORT_LIMIT if longest <= SHORT else 2 * longest
    return f"the wait limit is {limit:.1f} s (longest drain {longest:.2f} s)"


def together_verdict(starts):
    """`starts` maps (job, start) to (score, lost)."""
    got = [starts.get(key, ("not measured", False)) for key in RESTART_STARTS]
    said = []
    if any(lost for _, lost in got):
        said.append("a row was lost or wrong: a failure of its own")
    if any(score == "over" for score, _ in got):
        said.append("A alone is not enough: option 4 is needed too")
    elif not said:
        said.append("pass" if all(score == "measured" for score, _ in got) else "no result")
    return "; ".join(said)


def speed_runner(ratios):
    """One runner's pairs, each the decay-0 time over the normal time."""
    if len(ratios) != PAIRS:
        return "not measured"
    ranked = sorted(ratios)
    if ranked[HIGH] <= SLOWDOWN:
        return "passes"
    if ranked[LOW] > SLOWDOWN:
        return "too slow"
    return "no result"


def speed_verdict(runners):
    """`runners` maps a job to its ratios."""
    got = [speed_runner(runners.get(job, [])) for job in SPEED_JOBS]
    choice = "choice II" if got == ["passes"] * len(SPEED_JOBS) else "choice I stays"
    return f"{choice} (runners: {', '.join(got)})"


# A downloaded job log starts a line with the time; `gh run view --log` puts the
# job's and the step's names, each ended by a tab, before it.
JUDGE = re.compile(r"^(?:[^\t]*\t[^\t]*\t)?\ufeff?(?:\S+Z )?JUDGE (\{.*\})\s*$")


def judged(lines):
    """The three verdicts from a run's log lines."""
    drain, together, speed = {}, {}, {}
    for line in lines:
        found = JUDGE.match(line)
        if not found:
            continue
        got = json.loads(found[1])
        if got["test"] == "drain":
            drain[got["job"], got["start"]] = got["kind"], got["value"]
        elif got["test"] == "together":
            together[got["job"], got["start"]] = got["score"], got["lost"]
        else:
            speed.setdefault(got["job"], []).append(got["ratio"])
    return {"A drain": drain_verdict(drain), "B together": together_verdict(together),
            "C write speed": speed_verdict(speed)}


if __name__ == "__main__":
    logs = sorted(pathlib.Path(sys.argv[1]).glob("*.log"))
    for test, verdict in judged(line for log in logs for line in log.read_text(errors="replace").splitlines()).items():
        print(f"{test}: {verdict}")
