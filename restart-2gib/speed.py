"""The same writes with normal decay and with decay 0, in turn on one runner, with
no restart backlog. The rule is in rules.py.

speed.py JOB    (image tagged vellev:build; the settings are test values)

Each round is a fresh node at 2 GiB and an empty database, and 40,000 rows as 35
writes of 1,000 and then one of 5,000, one after another, timed until nothing waits and no tenant is unsettled. A
first round is not counted: if it takes over 120 s, set-up and all, the job stops.
"""
import json
import os
import sys
import time

JOB = int(sys.argv[1])
ARGS, sys.argv = sys.argv, ["share.py", "W", str(JOB)]  # share.py reads these as it is imported

import rules  # noqa: E402
import share  # noqa: E402
from share import say, sh, sql  # noqa: E402

sys.argv = ARGS

FLUSH_ROWS = 5_000
# The rows of each write. A tenant is saved only at FLUSH_ROWS unsaved rows, so the
# last write is that large: the last save then takes everything.
SIZES = (1_000,) * 35 + (FLUSH_ROWS,)
ROUND_WITHIN, AGAIN_AFTER = 600, 0.2
WARMUP_WITHIN = 120
TENANT = "a"  # one of share.TENANTS
KINDS = {"normal": "_RJEM_MALLOC_CONF=confirm_conf:true", "decay0": share.ALLOCATOR}


def set_to(log):
    """What the node's log says jemalloc was set to, by name, the last word kept."""
    said = {}
    for line in log.splitlines():
        key, _, value = line.partition("Set conf value: ")[2].partition(":")
        if key:
            said[key] = value.strip()
    return said


def wrong_allocator(kind, log):
    """None, or why the log does not show the node was set as `kind` asks."""
    said = set_to(log or "")
    if said.get("confirm_conf") != "true":
        return "the log does not say jemalloc read its settings"
    decay = [said.get(key) for key in share.DECAY]
    if kind == "decay0" and decay != ["0", "0"]:
        return f"decay is not shown to be 0: {decay}"
    if kind == "normal" and decay != [None, None]:
        return f"decay was set on a normal round: {decay}"
    return None


def body(i):
    """The i-th write of a round."""
    return share.docs_write(TENANT, sum(SIZES[:i]), SIZES[i])[0]


def one_round(kind, name, bodies):
    """Seconds the writes took on a fresh node of `kind`, and how many were refused."""
    sh("docker", "rm", "-f", "node", check=False)
    sh("docker", "volume", "rm", "-f", "speeddata")
    sql("drop database if exists speed with (force)")
    sql("create database speed")
    share.volumes("speeddata")
    share.create("speed", volume="speeddata", extra=[KINDS[kind], f"VELLEV_FLUSH_ROWS={FLUSH_ROWS}"])
    sampler = share.start()
    if not share.ready(300):
        share.void(f"round {name}: the node did not become ready")
    wrong = wrong_allocator(kind, share.whole_log())
    if wrong:
        share.void(f"round {name}: {wrong}")
    share.tenant(TENANT)
    share.collection(TENANT, "docs", share.STUB)
    refused, began = 0, time.time()
    for body in bodies:
        while True:
            status, said, _ = share.post(TENANT, body)
            if status == 200:
                break
            if status not in (429, 503) or time.time() - began > ROUND_WITHIN:
                share.void(f"round {name}: a write was answered {status}: {said[:300]}")
            refused += 1
            time.sleep(AGAIN_AFTER)
    share.settled()
    seconds = time.time() - began
    sampler.stop()
    if share.oom_killed() or not share.running():
        share.void(f"round {name}: the node did not stay up")
    say(f"SPEED round={name} kind={kind} seconds={seconds:.2f} refused={refused} {sampler.figures()}")
    return seconds, refused


def pairs(bodies, run=one_round):
    """The ratios, the order within a pair swapped from one pair to the next."""
    ratios = []
    for pair in range(1, rules.PAIRS + 1):
        order = ("normal", "decay0") if pair % 2 else ("decay0", "normal")
        took = {kind: run(kind, f"{pair}-{kind}", bodies)[0] for kind in order}
        ratios.append(took["decay0"] / took["normal"])
        say("JUDGE " + json.dumps({"test": "speed", "job": JOB, "pair": pair, "ratio": round(ratios[-1], 4)}))
    return ratios


def warm_up(bodies, run=one_round):
    """The round that is not counted, timed whole: the job stops if rounds this
    long would not fit it."""
    began = time.time()
    run("normal", "warm-up, not counted", bodies)  # the stub works out its vectors once
    took = time.time() - began
    say(f"WARMUP seconds={took:.1f}, set-up included; the most allowed is {WARMUP_WITHIN}")
    if took > WARMUP_WITHIN:
        share.void(f"the warm-up round took {took:.1f} s, over {WARMUP_WITHIN}")


def main():
    built = os.environ.get("BUILT_SHA")
    say(f"BUILD {built}, image {sh('docker', 'image', 'inspect', '-f', '{{.Id}}', 'vellev:build').strip()}")
    if built != share.BUILD:
        share.void(f"the built commit is {built}, not {share.BUILD}")
    share.stub_answers()
    share.volumes("models")
    bodies = [body(i) for i in range(len(SIZES))]
    warm_up(bodies)
    ratios = pairs(bodies)
    say(f"DONE speed job {JOB}: this runner {rules.speed_runner(ratios)}; "
        f"ratios sorted {[round(r, 3) for r in sorted(ratios)]}")


if __name__ == "__main__":
    main()
