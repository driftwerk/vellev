"""The rules of DESIGN.md, applied to what the runs recorded.

judge.py record FILE key=value...
judge.py table OUT ARM RUNS_PER_BUILD : the verdict; exit 0 pass, 1 fail, 2 not a pass
"""
import datetime, glob, json, os, re, sys

LIMIT = 2 << 30


def node_line(percent):
    """As the node works its own line out of memory.max (MemoryFiles::hard_line)."""
    return LIMIT // 100 * percent + LIMIT % 100 * percent // 100


PASS_LINE = node_line(85)
OVER_LINE = "peak anon at or over the line"
# The longest the memory samples may leave unseen, at either end or between two.
GAP_AT_MOST = 2
# line60: how far over its own line a run of the change may not go. It is the
# room the real line leaves under the limit.
OVER_AT_MOST = 307 << 20
TENANTS = 64
# At least this many must still be acknowledged in the load's last seconds.
STILL_WRITING, AT_THE_END = 16, 30
STOPPED = "at the memory line: a merge is stopped"
LET_GO = "let go of a tenant at the memory line"
LOG_LINES = {
    "put_again": "a head file was not put; trying again",
    "merge_stopped_at_line": STOPPED,
    "let_go_at_line": LET_GO,
}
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


def stops_then_let_go(path, began, ended):
    """(stopped at, let go at) for each stop followed by a let-go, both logged
    between began and ended. The stop's line names no tenant: the two are
    matched by order and time, not by tenant."""
    events = []
    try:
        with open(path, errors="replace") as f:
            for line in f:
                stopped = STOPPED in line
                if not stopped and LET_GO not in line:
                    continue
                try:
                    at = datetime.datetime.fromisoformat(json.loads(line)["timestamp"]).timestamp()
                except (ValueError, KeyError, TypeError):
                    continue
                if began <= at <= ended:
                    events.append((at, stopped))
    except OSError:
        return []
    pairs, stop = [], None
    # A stable sort: lines of one instant keep the order they were logged in.
    for at, stopped in sorted(events, key=lambda event: event[0]):
        if stopped:
            stop = at
        elif stop is not None:
            pairs.append((stop, at))
            stop = None
    return pairs


def under_throttle(pairs, windows):
    """Whether a pair lies within a throttle, while it was on."""
    return any(on <= stopped and let_go <= off
               for stopped, let_go in pairs for on, off in windows)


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


def over_line(run, load):
    """Bytes the load's peak anon went past the run's own line; less than 0 under it."""
    return load["peak_anon"] - node_line(int(run.get("line", 85)))


def judge_run(run, load, proxy, logs):
    """(failures, reasons the run proves nothing) of one run."""
    failed, nothing = [], []
    killed = any("oomkilled=true" in str(v) for v in run.values())
    if killed:
        failed.append("killed for memory")
    for key, value in run.items():
        if key.startswith("end_") and key != "end_final" and "running=false" in value and not killed:
            failed.append(f"node had stopped when removed: {key} {value}")
    if "after_load" not in run:
        return failed, ["no run: the store or the node did not start, or the load wrote nothing"]
    if not killed and run.get("after_load") != "oomkilled=false running=true":
        failed.append(f"node not running after the load: {run.get('after_load')}")
    if any(key.startswith("restart_") for key in run):
        failed.append("the node was started again")
    for key in ("after_check", "end_final"):
        if key not in run:
            nothing.append(f"no node state recorded at {key}")
        elif "running=true" not in run[key]:
            failed.append(f"node not running at {key}: {run[key]}")
    if run.get("rows") == "bad":
        failed.append("acknowledged rows missing or wrong")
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
    elif run.get("arm") == "line60":
        if over_line(run, load) >= OVER_AT_MOST:
            failed.append(f"peak anon went {over_line(run, load) / 2**20:.1f} MiB over its line, 307 or more")
    elif load["peak_anon"] >= PASS_LINE:
        failed.append(f"{OVER_LINE}: {load['peak_anon']}, the line {PASS_LINE}")
    # A node that stopped taking writes holds little memory for want of load.
    # main may: writers closed by the throttle are the fault being fixed.
    if run.get("build") == "change" and not killed:
        after = acked_after_throttle(load, proxy)
        if after != TENANTS:
            nothing.append(f"tenants acknowledged after the throttle ended: {after}, not all {TENANTS}")
        at_end = acked_at_the_end(load)
        if at_end is None or at_end < STILL_WRITING:
            nothing.append(f"tenants acknowledged in the final {AT_THE_END} s of the load: {at_end}, "
                           f"under {STILL_WRITING}")
    wanted = float(run.get("throttle", 0))
    throttle = load.get("throttle", {})
    if not proxy.get("refused_log"):
        nothing.append("the proxy refused no log put")
    if proxy.get("refused_other", 0):
        nothing.append("the proxy refused something that is not a log put")
    windows = proxy.get("windows") or []
    if len(windows) != 1 or windows[0][1] - windows[0][0] < wanted - 0.01:
        nothing.append("not exactly one throttle of the asked length")
    started = throttle.get("started")
    if started is None:
        nothing.append("the throttle never started: not all writers had written")
    elif not killed and load.get("took", 0) < started + wanted:
        nothing.append("the throttle did not last its time under load")
    if started is not None and throttle.get("writers_acked_before") != 64:
        nothing.append("not all 64 writing when the throttle started")
    if run.get("arm") == "throttle10" and run.get("build") == "change":
        later = [n for n in proxy.get("landed_after_refusals", []) if n >= ONE_CLIENT_TRY]
        if not later or not logs.get("put_again"):
            nothing.append("no put failed and then landed on a later try")
    return failed, nothing


def table(out, arm, wanted_runs):
    verdict, seen, reached_by_change = 0, {"main": 0, "change": 0}, 0
    change_over = change_failed_otherwise = main_over = False
    reached_while_on = 0
    for path in sorted(glob.glob(f"{out}/*.run.json")):
        run = read(path)
        if run.get("arm") != arm:
            continue
        name = os.path.basename(path).removesuffix(".run.json")
        load, proxy = read(f"{out}/{name}.sum.json"), read(f"{out}/{name}.proxy.json")
        logs = count_logs(out, name)
        failed, nothing = judge_run(run, load, proxy, logs)
        seen[run.get("build")] += 1
        statuses = load.get("statuses", {}).get("write", {})
        restarts = sum(1 for key in run if re.match("restart_", key))
        began = load.get("began", 0)
        pairs = stops_then_let_go(f"{out}/{name}.node.log", began, began + load.get("took", 0)) if began else []
        reached = bool(pairs)
        reached_by_change += reached and run.get("build") == "change"
        reached_while_on += run.get("build") == "change" and under_throttle(pairs, proxy.get("windows") or [])
        leases_lost = [v for k, v in load.get("last_metrics", {}).items() if 'change="lost"' in k]
        print(f"{name}: leases lost {leases_lost}, peak anon {load.get('peak_anon', 0) / 2**20:.0f} MiB (line {PASS_LINE / 2**20:.0f}), "
              f"killed {any('oomkilled=true' in str(v) for v in run.values())}, restarts {restarts}, "
              f"rows {run.get('rows')}, acked rows {load.get('rows')}, 429s {statuses.get('429', 0)}, "
              f"write statuses {statuses}, log puts refused {proxy.get('refused_log')}, "
              f"proxy 502s {proxy.get('upstream_errors')} (502s and 503s to other than log puts {proxy.get('refused_other')}), "
              f"memory samples {load.get('cgroup_first')} to {load.get('cgroup_last')} s, longest gap {load.get('cgroup_gap')} s, {logs}, "
              f"tenants acked after the throttle {acked_after_throttle(load, proxy)}, "
              f"tenants acked in the final {AT_THE_END} s {acked_at_the_end(load)}, "
              f"line point reached {reached}, under the throttle "
              f"{under_throttle(pairs, proxy.get('windows') or [])}")
        if arm == "line60" and load.get("peak_anon"):
            print(f"  peak anon over its own line ({node_line(int(run.get('line', 85))) / 2**20:.0f} MiB) by "
                  f"{over_line(run, load) / 2**20:.1f} MiB")
        # main is what the change is compared with: what it does is reported,
        # and a run of it that proves nothing still spoils the comparison.
        if run.get("build") == "change":
            over = sum(why.startswith(OVER_LINE) for why in failed)
            change_over |= over > 0
            change_failed_otherwise |= len(failed) > over
        elif arm != "line60":
            main_over |= load.get("peak_anon", 0) >= PASS_LINE
        if nothing and verdict == 0:
            verdict = 2
        for why in failed:
            print(f"  FAILED ({run.get('build')}): {why}")
        for why in nothing:
            print(f"  PROVES NOTHING: {why}")
    if change_failed_otherwise or (change_over and not main_over):
        verdict = 1
    elif change_over:
        print("main went over the line too: the change is not blamed for going over, and this is still not a pass")
        verdict = 2
    if min(seen.values()) < wanted_runs:
        print(f"runs missing: {seen}, {wanted_runs} of each wanted")
        verdict = verdict or 2
    if arm == "line60" and not reached_by_change:
        print("no run of the change stopped a merge and let its tenant go at the line: the point was not tested")
        verdict = verdict or 2
    quoted = ""
    if arm == "line60" and verdict == 0:
        quoted = (f"; a stop and let-go while the throttle was on: in {reached_while_on} run(s) of the change"
                  if reached_while_on else
                  "; no run of the change had a stop and let-go while the throttle was on: that case was not tested")
    print(f"VERDICT {arm}: {('PASS', 'FAIL', 'NOT A PASS')[verdict]}{quoted}")
    return verdict


if __name__ == "__main__":
    if sys.argv[1] == "record":
        kept = read(sys.argv[2])
        kept.update(pair.split("=", 1) for pair in sys.argv[3:])
        with open(sys.argv[2], "w") as f:
            json.dump(kept, f)
    else:
        sys.exit(table(sys.argv[2], sys.argv[3], int(sys.argv[4])))
