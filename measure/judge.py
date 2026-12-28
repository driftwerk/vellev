"""The rules of DESIGN.md, applied to what the runs recorded.

judge.py record FILE key=value...
judge.py table OUT ARM RUNS_PER_BUILD : the verdict; exit 0 pass, 1 fail, 2 not a pass
"""
import glob, json, os, re, sys

# As the node's own line: MemoryFiles::hard_line, 85% of a 2 GiB memory.max.
LIMIT = 2 << 30
PASS_LINE = LIMIT // 100 * 85 + LIMIT % 100 * 85 // 100
LOG_LINES = {
    "put_again": "a head file was not put; trying again",
    "merge_stopped_at_line": "at the memory line: a merge is stopped",
    "let_go_at_line": "let go of a tenant at the memory line",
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


def judge_run(run, load, proxy, logs):
    """(failures, reasons the run proves nothing) of one run."""
    failed, nothing = [], []
    if "after_load" not in run:
        return failed, ["no run: the store or the node did not start, or the load wrote nothing"]
    killed = any("oomkilled=true" in str(v) for v in run.values())
    if killed:
        failed.append("killed for memory")
    elif run.get("after_load") != "oomkilled=false running=true":
        failed.append(f"node not running after the load: {run.get('after_load')}")
    if run.get("rows") == "bad":
        failed.append("acknowledged rows missing or wrong")
    elif run.get("rows") != "ok":
        nothing.append("rows not checked")
    if not load or load.get("cgroup_samples", 0) < 100:
        nothing.append("no memory samples")
    elif load["peak_anon"] >= PASS_LINE:
        failed.append(f"peak anon {load['peak_anon']} at or over the line {PASS_LINE}")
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
        reached = bool(logs["merge_stopped_at_line"] and logs["let_go_at_line"])
        reached_by_change += reached and run.get("build") == "change"
        leases_lost = [v for k, v in load.get("last_metrics", {}).items() if 'change="lost"' in k]
        print(f"{name}: leases lost {leases_lost}, peak anon {load.get('peak_anon', 0) / 2**20:.0f} MiB (line {PASS_LINE / 2**20:.0f}), "
              f"killed {any('oomkilled=true' in str(v) for v in run.values())}, restarts {restarts}, "
              f"rows {run.get('rows')}, acked rows {load.get('rows')}, 429s {statuses.get('429', 0)}, "
              f"write statuses {statuses}, log puts refused {proxy.get('refused_log')}, {logs}, "
              f"line point reached {reached}")
        # main is what the change is compared with: what it does is reported,
        # and a run of it that proves nothing still spoils the comparison.
        if run.get("build") == "change" and failed and arm != "line60":
            verdict = 1
        elif run.get("build") == "change" and arm == "line60" and any("peak anon" not in f for f in failed):
            verdict = 1
        if nothing and verdict == 0:
            verdict = 2
        for why in failed:
            print(f"  FAILED ({run.get('build')}): {why}")
        for why in nothing:
            print(f"  PROVES NOTHING: {why}")
    if min(seen.values()) < wanted_runs:
        print(f"runs missing: {seen}, {wanted_runs} of each wanted")
        verdict = verdict or 2
    if arm == "line60" and not reached_by_change:
        print("no run of the change stopped a merge and let its tenant go at the line: the point was not tested")
        verdict = verdict or 2
    print(f"VERDICT {arm}:", ("PASS", "FAIL", "NOT A PASS")[verdict])
    return verdict


if __name__ == "__main__":
    if sys.argv[1] == "record":
        kept = read(sys.argv[2])
        kept.update(pair.split("=", 1) for pair in sys.argv[3:])
        with open(sys.argv[2], "w") as f:
            json.dump(kept, f)
    else:
        sys.exit(table(sys.argv[2], sys.argv[3], int(sys.argv[4])))
