"""The rules of DESIGN-2.md, applied to what the runs recorded.

judge.py record FILE key=value...
judge.py table OUT ARM RUNS_PER_BUILD : the verdict; exit 0 pass, 1 fail, 2 not a pass
"""
import glob, json, os, re, statistics, sys

LIMIT = 2 << 30
MIB = 1 << 20


def node_line(percent):
    """As the node works its own line out of memory.max (MemoryFiles::hard_line)."""
    return LIMIT // 100 * percent + LIMIT % 100 * percent // 100


# Writes are refused from here (hard line 85%, less 10).
WRITE_LINE = node_line(75)
# Anon this high when the throttle starts is within 200 MiB of the write line.
NEAR_AT_START = WRITE_LINE - 200 * MIB
# The longest the memory samples may leave unseen, at either end or between two.
GAP_AT_MOST = 2
TENANTS = [f"t{t}" for t in range(1, 65)]
AT_THE_END = 30
ACKED_BEFORE = 10  # seconds before the throttle
UNANSWERED_FOR = 5
# Limit 7: over READING_AT_MOST is not a pass, at READING_FAILS or more a fail.
READING_AT_MOST, READING_FAILS, FLOOR = 205 * MIB, 246 * MIB, 125 * MIB
# Limit 6.
RETRY_AT_MOST = 40 * MIB
BEFORE_SPAN, BEFORE_SAMPLES = 3, 10
HELD_SAMPLES = {"change": 10, "main": 3}
LEFT_OUT = 0.2  # seconds before the held span's end
FIRST_SAMPLES, LATER_SAMPLES = 4, 15
HELD_WRITES = ("writes_held_for_memory_total", "writes_held_at_memory_line_total")
LOG_LINES = {"put_again": "a head file was not put; trying again"}
# One put by the store client is at most 1 + STORE_RETRIES requests, so a key
# refused this often that then landed, landed on a later try of the node's own.
ONE_CLIENT_TRY = 4


def read(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def count_logs(out, name):
    counts = dict.fromkeys(LOG_LINES, 0)
    for path in glob.glob(f"{out}/{name}*node.log"):
        with open(path, errors="replace") as f:
            for line in f:
                for key, text in LOG_LINES.items():
                    counts[key] += text in line
    return counts


def acked_after_throttle(load, proxy):
    """How many tenants had a write acknowledged after the throttle ended, or
    None if there was no throttle."""
    windows = proxy.get("windows") or []
    if not windows:
        return None
    ended = max(off for _, off in windows)
    return sum(at > ended for at in load.get("last_acked", {}).values())


def acked_at_the_end(load):
    """How many tenants had their last acknowledgement in the load's final
    AT_THE_END seconds, or None if the load's times were not recorded."""
    if "began" not in load or "took" not in load:
        return None
    since = load["began"] + load["took"] - AT_THE_END
    return sum(at >= since for at in load.get("last_acked", {}).values())


def first_answers(data):
    """When each large batch that has been answered was first answered."""
    return [sent["answers"][0][0] for sent in data.get("large", {}).values() if sent["answers"]]


def held_span(data, proxy):
    """((throttle start, held from, held to), None), or (None, why not). Held
    from when the proxy has refused a log put of all 64 tenants until 0.2 s
    before the first answer to a large batch or the throttle's end."""
    windows = proxy.get("windows") or []
    if len(windows) != 1:
        return None, "not one throttle"
    on, off = windows[0]
    refused = proxy.get("tenants_refused", {})
    if any(name not in refused for name in TENANTS):
        return None, "not all 64 tenants had a log put refused"
    start = max(refused[name] for name in TENANTS)
    end = min(first_answers(data) + [off]) - LEFT_OUT
    if end <= start:
        return None, "the span ended before all 64 were held"
    return (on, start, end), None


def within(samples, since, until):
    """The readings made wholly between since and until."""
    return [s for s in samples if since <= s["at"] and s["at"] + s["took"] <= until]


def readings(data, proxy, load, build):
    """What limits 6 and 7 are judged on, in bytes, each None with why if it
    cannot be taken; and the same of anon."""
    taken = {"reading": None, "retry": None, "anon": None, "why": None, "retry_why": None}
    span, why = held_span(data, proxy)
    if span is None:
        taken["why"] = taken["retry_why"] = why
        return taken
    on, start, end = span
    began = load.get("began", 0)
    anon = [(began + s["t"], s["cg_anon"]) for s in data.get("cgroup", []) if "cg_anon" in s]
    anon_before = [a for at, a in anon if on - BEFORE_SPAN <= at < on]
    anon_held = [a for at, a in anon if start <= at <= end]
    if anon_before and anon_held:
        taken["anon"] = max(anon_held) - statistics.median(anon_before)
    fine = [s for s in data.get("fine", []) if None not in (s.get("allocated"), s.get("unflushed_rows"))]
    before, held = within(fine, on - BEFORE_SPAN, on), within(fine, start, end)
    if len(before) < BEFORE_SAMPLES:
        taken["why"] = f"{len(before)} readings before the throttle, under {BEFORE_SAMPLES}"
    elif len(held) < HELD_SAMPLES[build]:
        taken["why"] = f"{len(held)} readings while held, under {HELD_SAMPLES[build]}"
    else:
        since, until = before[0]["at"], held[-1]["at"]
        if len({s["unflushed_rows"] for s in fine if since <= s["at"] <= until}) != 1:
            taken["why"] = "unflushed_rows moved: rows arrived or a flush ran"
    if taken["why"]:
        taken["retry_why"] = taken["why"]
        return taken
    taken["reading"] = (statistics.median(s["allocated"] for s in held)
                        - statistics.median(s["allocated"] for s in before))
    first = [s["allocated"] for s in held if s["at"] < start + 1]
    later = [s["allocated"] for s in held if s["at"] >= start + 1]
    if len(first) < FIRST_SAMPLES or len(later) < LATER_SAMPLES:
        taken["retry_why"] = (f"{len(first)} readings in the first second and {len(later)} after, "
                              f"under {FIRST_SAMPLES} and {LATER_SAMPLES}")
    else:
        taken["retry"] = max(later) - max(first)
    return taken


def held_writes(data, until=None, began=0):
    """The most either count of writes held for memory reached, or None if the
    counts were not recorded."""
    counts = [s[key] for s in data.get("samples", []) for key in HELD_WRITES
              if key in s and (until is None or began + s["t"] <= until)]
    return max(counts) if counts else None


def anon_at(data, load, when):
    """anon as the last sample before `when` had it, or None."""
    began = load.get("began", 0)
    seen = [s["cg_anon"] for s in data.get("cgroup", []) if "cg_anon" in s and began + s["t"] <= when]
    return seen[-1] if seen else None


def judge_run(run, load, proxy, logs, data):
    """(failures, reasons the run proves nothing) of one run. A failure is
    (limit, text); the limit is what main can share with the change."""
    failed, nothing = [], []
    build, change = run.get("build"), run.get("build") == "change"
    killed = any("oomkilled=true" in str(v) for v in run.values())
    if killed:
        failed.append((1, "killed for memory"))
    for key, value in run.items():
        if key.startswith("end_") and key != "end_final" and "running=false" in value and not killed:
            failed.append((1, f"node had stopped when removed: {key} {value}"))
    if "after_load" not in run:
        return failed, ["no run: the store or the node did not start, or the load wrote nothing"]
    if not killed and run.get("after_load") != "oomkilled=false running=true":
        failed.append((1, f"node not running after the load: {run.get('after_load')}"))
    if any(key.startswith("restart_") for key in run):
        failed.append((1, "the node was started again"))
    for key in ("after_check", "end_final"):
        if key not in run:
            nothing.append(f"no node state recorded at {key}")
        elif "running=true" not in run[key]:
            failed.append((1, f"node not running at {key}: {run[key]}"))
    if run.get("rows") == "bad":
        failed.append((2, "acknowledged rows missing or wrong"))
    elif run.get("rows") != "ok":
        nothing.append("rows not checked")

    if not load or load.get("cgroup_samples", 0) < 100:
        nothing.append("no memory samples")
    first, last, gap = (load.get(key) for key in ("cgroup_first", "cgroup_last", "cgroup_gap"))
    # A killed node's samples end with it.
    cut_short = not killed and last is not None and last < load.get("took", 0) - GAP_AT_MOST
    if None in (first, last, gap) or first > GAP_AT_MOST or cut_short:
        nothing.append("the memory samples do not cover the whole load")
    elif gap > GAP_AT_MOST:
        nothing.append(f"the memory samples have a gap of {gap:.1f} s, over {GAP_AT_MOST}")
    # A peak seen is over the line however much else went unseen.
    if not load.get("peak_anon"):
        nothing.append("no peak of anon recorded")
    elif load["peak_anon"] >= WRITE_LINE:
        failed.append((3, f"peak anon {load['peak_anon']}, the write line {WRITE_LINE}"))
    held = held_writes(data)
    if held is None:
        nothing.append("the counts of writes held for memory were not recorded")
    elif held:
        failed.append((4, f"writes held for memory or at the memory line: {held:.0f}"))

    wanted = float(run.get("throttle", 0))
    if proxy.get("refused_other", 0):
        nothing.append("the proxy refused something that is not a log put")
    refused = proxy.get("tenants_refused", {})
    missed = sum(name not in refused for name in TENANTS)
    if missed:
        nothing.append(f"the proxy refused no log put of {missed} of the 64 tenants")
    windows = proxy.get("windows") or []
    on = windows[0][0] if len(windows) == 1 else None
    if on is None or windows[0][1] - on < wanted - 0.01:
        nothing.append("not exactly one throttle of the asked length")
    if on is not None:
        if not killed and load.get("began", 0) + load.get("took", 0) < on + wanted:
            nothing.append("the load ended before the throttle did")
        anon = anon_at(data, load, on)
        if anon is None or anon >= NEAR_AT_START:
            nothing.append(f"anon when the throttle started: {anon}, not under {NEAR_AT_START}")
        if held_writes(data, on, load.get("began", 0)):
            nothing.append("a write had been held for memory when the throttle started")
        lately = data.get("acked_before", {})
        recent = sum(lately.get(name, 0) >= on - ACKED_BEFORE for name in TENANTS)
        if recent < 64:
            nothing.append(f"tenants acknowledged in the {ACKED_BEFORE} s before the throttle: {recent}, not all 64")

    taken = readings(data, proxy, load, build)
    if change:
        if not killed:
            answers = [data.get("large", {}).get(name, {}).get("answers", []) for name in TENANTS]
            ended = load.get("began", 0) + load.get("took", 0)
            done = sum(any(status == 200 and at <= ended for at, status in mine) for mine in answers)
            at_end = acked_at_the_end(load)
            if done < 64:
                failed.append((5, f"large batches acknowledged before the load ended: {done}, not all 64"))
            if at_end != 64:
                failed.append((5, f"tenants acknowledged in the final {AT_THE_END} s: {at_end}, not all 64"))
        if taken["retry"] is not None and taken["retry"] > RETRY_AT_MOST:
            failed.append((6, f"rose {taken['retry'] / MIB:.1f} MiB after the first second, over 40"))
        if run.get("arm") == "throttle10":
            later = [n for n in proxy.get("landed_after_refusals", []) if n >= ONE_CLIENT_TRY]
            if not later or not logs.get("put_again"):
                nothing.append("no put failed and then landed on a later try")
        sent = data.get("large", {})
        unanswered = None
        if on is not None and all(name in sent for name in TENANTS):
            since = max([sent[name]["sent"] for name in TENANTS] + [on])
            unanswered = min(first_answers(data) + [windows[0][1]]) - since
        if unanswered is None or unanswered < UNANSWERED_FOR:
            nothing.append(f"the 64 large batches were not all unanswered at once for {UNANSWERED_FOR} s: {unanswered}")
        if taken["retry"] is None:
            nothing.append(f"limit 6 could not be taken: {taken['retry_why']}")
        if taken["reading"] is None:
            nothing.append(f"limit 7 could not be taken: {taken['why']}")
        elif taken["reading"] < FLOOR:
            nothing.append(f"the reading of limit 7 is {taken['reading'] / MIB:.1f} MiB, under the floor of 125")
    if taken["reading"] is not None and taken["reading"] > READING_AT_MOST:
        failed.append((7, f"held batches {taken['reading'] / MIB:.1f} MiB of live allocations, over 205"))
    return failed, nothing


def mib(value):
    return "not taken" if value is None else f"{value / MIB:.1f} MiB"


def quoted(name, run, load, proxy, logs, data):
    """What is quoted with any result, for one run."""
    began, windows = load.get("began", 0), proxy.get("windows") or []
    cgroup = [(began + s["t"], s["cg_anon"]) for s in data.get("cgroup", []) if "cg_anon" in s]
    on, off = windows[0] if len(windows) == 1 else (None, None)
    start = anon_at(data, load, on) if on is not None else None
    during = [a for at, a in cgroup if on is not None and on <= at <= off]
    final = [a for at, a in cgroup if at >= began + load.get("took", 0) - AT_THE_END]
    taken = readings(data, proxy, load, run.get("build"))
    statuses = load.get("statuses", {}).get("write", {})
    restarts = sum(1 for key in run if re.match("restart_", key))
    leases_lost = [v for k, v in load.get("last_metrics", {}).items() if 'change="lost"' in k]
    print(f"{name}: peak anon {mib(load.get('peak_anon'))} (write line {WRITE_LINE / MIB:.0f}), "
          f"at the throttle's start {mib(start)}, highest in the final {AT_THE_END} s {mib(max(final, default=None))}, "
          f"rise while throttled {mib(max(during) - start if during and start is not None else None)}")
    print(f"  limit 7 reading {mib(taken['reading'])}" + (f" ({taken['why']})" if taken["why"] else "")
          + f", the same of anon {mib(taken['anon'])}"
          + (f", limit 6 difference {mib(taken['retry'])}" + (f" ({taken['retry_why']})" if taken["retry_why"] else "")
             if run.get("build") == "change" else "")
          + f"; {load.get('readings')} readings, median {load.get('reading_took', 0) * 1000:.0f} ms each")
    print(f"  killed {any('oomkilled=true' in str(v) for v in run.values())}, restarts {restarts}, rows {run.get('rows')}, "
          f"acked rows {load.get('rows')}, write statuses {statuses}, leases lost {leases_lost}, "
          f"tenants acked after the throttle {acked_after_throttle(load, proxy)}, "
          f"in the final {AT_THE_END} s {acked_at_the_end(load)}, log puts refused {proxy.get('refused_log')}, "
          f"proxy 502s {proxy.get('upstream_errors')} (502s and 503s to other than log puts {proxy.get('refused_other')}), "
          f"memory samples {load.get('cgroup_first')} to {load.get('cgroup_last')} s, longest gap {load.get('cgroup_gap')} s, {logs}")


def table(out, arm, wanted_runs):
    seen = {"main": 0, "change": 0}
    of_change, of_main, unproven = [], set(), False
    main_all_back = True
    for path in sorted(glob.glob(f"{out}/*.run.json")):
        run = read(path)
        if run.get("arm") != arm:
            continue
        name = os.path.basename(path).removesuffix(".run.json")
        load, proxy = read(f"{out}/{name}.sum.json"), read(f"{out}/{name}.proxy.json")
        data, logs = read(f"{out}/{name}.json"), count_logs(out, name)
        build = run.get("build")
        failed, nothing = judge_run(run, load, proxy, logs, data)
        seen[build] += 1
        quoted(name, run, load, proxy, logs, data)
        for limit, why in failed:
            print(f"  over limit {limit} ({build}): {why}")
        for why in nothing:
            print(f"  PROVES NOTHING: {why}")
        unproven |= bool(nothing)
        if build == "change":
            of_change += [(limit, why, readings(data, proxy, load, build)["reading"]) for limit, why in failed]
        else:
            of_main |= {limit for limit, _ in failed}
            main_all_back &= acked_after_throttle(load, proxy) == 64
    fail = doubt = False
    for limit, why, reading in of_change:
        if limit == 7 and reading < READING_FAILS:
            print(f"limit 7: over 205 and under 246 MiB may be buffers, so not a pass and not a fail: {why}")
            doubt = True
        elif limit in (3, 4, 7) and limit in of_main:
            print(f"main was over limit {limit} too: the change is not blamed for it, and this is still not a pass")
            doubt = True
        else:
            fail = True
    missing = min(seen.values()) < wanted_runs
    if missing:
        print(f"runs missing: {seen}, {wanted_runs} of each wanted")
    if not main_all_back:
        print("not all 64 of main's tenants were acknowledged after the throttle in every run: "
              "main's peak is not set against the change's as a use of more memory")
    verdict = 1 if fail else 2 if doubt or unproven or missing else 0
    print(f"VERDICT {arm}: {('PASS', 'FAIL', 'NOT A PASS')[verdict]}")
    return verdict


if __name__ == "__main__":
    if sys.argv[1] == "record":
        kept = read(sys.argv[2])
        kept.update(pair.split("=", 1) for pair in sys.argv[3:])
        with open(sys.argv[2], "w") as f:
            json.dump(kept, f)
    else:
        sys.exit(table(sys.argv[2], sys.argv[3], int(sys.argv[4])))
