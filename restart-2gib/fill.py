"""The filling node 1 stage of share.py, alone, three times a job, with A's segment
folder on a loop mount (LOOP) or on the volume like the rest (PLAIN).

fill.py ARM JOB    (image tagged vellev:build; the settings are test values)

Each fill starts from empty volumes and a new database, and prints one
FILL_RESULT line. After a kill the kernel's whole report is printed.
"""
import os, sys, time, traceback

ARM, JOB = sys.argv[1], int(sys.argv[2])
assert ARM in ("LOOP", "PLAIN")
sys.argv = ["share.py", "R", str(JOB)]  # the rows of job JOB, the same in both arms

import share
from share import say, sh, sql

FILLS = 3
KEYS = ("anon", "file", "file_dirty", "file_writeback", "file_mapped", "slab")


class Stopped(BaseException):
    """A fill ended early. Not an Exception: nothing on the way up may catch it."""


def stop_fill(why):
    raise Stopped(why)


# Where share.py would end the job, end this fill instead.
share.fill_problem = share.finding = share.void = stop_fill


class Sampler(share.Sampler):
    """share.py's readings, and memory.stat at the highest memory.current."""

    def __init__(self):
        self.top, self.at_top = 0, {}
        super().__init__()

    def run(self):
        while not self.done.is_set():
            try:
                with open(f"{self.base}/memory.current") as f:
                    current = int(f.read())
                stat = self.fields("memory.stat")
                self.read += 1
                self.anon = max(self.anon, int(stat["anon"]))
                if current >= self.top:  # of equal readings, the latest
                    self.top, self.at_top = current, {key: int(stat[key]) for key in KEYS}
                self.oom_kills = max(self.oom_kills, int(self.fields("memory.events")["oom_kill"]))
            except (OSError, KeyError, ValueError):
                pass
            self.done.wait(0.02)


share.Sampler = Sampler


def clear(segments):
    """Nothing of an earlier fill is left, and the host's page cache is dropped."""
    sh("docker", "rm", "-f", "node", "control", check=False)
    if segments and os.path.exists(share.FROZEN):
        sh("sudo", "umount", segments)
        sh("sudo", "rm", "-f", share.FROZEN)
    for volume in ("data", "models", "modeldata"):
        sh("docker", "volume", "rm", "-f", volume)
    sql("drop database if exists base with (force)")
    sh("sudo", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches")


def one_fill(n):
    say(f"FILL_START arm={ARM} job={JOB} fill={n} at {share.now()}")
    ledger, sampler, segments = None, None, None
    why, node_id, report = "", "", ""
    clear(None)  # so that the first fill starts as the others do
    sh("sudo", "dmesg", "-C")
    try:
        share.volumes("data", "models")
        share.fetch_model()
        data = sh("docker", "volume", "inspect", "-f", "{{.Mountpoint}}", "data").strip()
        segments = f"{data}/store/a/0/segment"
        sh("sudo", "mkdir", "-p", segments)
        if ARM == "LOOP":
            sh("sudo", "truncate", "-s", share.FROZEN_SIZE, share.FROZEN)
            sh("sudo", "mkfs.ext4", "-q", "-F", share.FROZEN)
            sh("sudo", "mount", "-o", "loop", share.FROZEN, segments)
            sh("sudo", "rmdir", f"{segments}/lost+found")
        sh("sudo", "chown", "-R", "10001:10001", f"{data}/store")
        sql("create database base")
        ledger = share.Ledger(f"{share.TEMP}/ledger-fill.jsonl")
        share.create("base", extra=[f"VELLEV_FLUSH_ROWS={share.FILL_FLUSH_ROWS}"])
        node_id = share.inspect("{{.Id}}")
        sampler = share.start()
        if not share.ready(300):
            stop_fill("filling node 1 did not become ready")
        share.limit_proof()
        sh("sudo", "dmesg", "-C")  # the control's kill is not the node's
        for name in share.TENANTS:
            share.tenant(name)
        share.collection("a", "docs", share.STUB)
        share.collection("a", "notes", share.LOCAL)
        share.collection("b", "docs", share.STUB)
        for name, total in (("b", share.ROWS_B), ("a", share.ROWS_A)):
            for first in range(0, total, share.FILL_ROWS):
                share.taken(name, first, share.FILL_ROWS, ledger)
                share.settled()
                share.say_segments(data, f"{first + share.FILL_ROWS} rows of {name}")
        say(f"FILL flushed: resident {share.gauge('vellev_tenants_resident_bytes')} bytes")
        if share.oom_killed() or not share.running():
            stop_fill("filling node 1 did not stay up")
        sh("docker", "stop", "-t", "60", "node")
    except Stopped as e:
        why = str(e)
    except Exception as e:
        why = f"the driver or the runner failed: {e}"
        say(traceback.format_exc())
    if sampler:
        sampler.stop()
    report = sh("sudo", "dmesg", check=False)
    killed = bool(sampler and sampler.oom_kills)
    killed = killed or any("oom-kill:" in line and node_id and node_id in line for line in report.splitlines())
    if share.node_exists():
        killed = killed or share.oom_killed()
        state = share.inspect("{{.State.Status}} exit={{.State.ExitCode}}")
    else:
        state = "no node"
    top = sampler.at_top if sampler else {}
    at_top = " ".join(f"{key}_MiB={top[key] >> 20}" if key in top else f"{key}_MiB=?" for key in KEYS)
    say(f"FILL_RESULT arm={ARM} job={JOB} fill={n} killed={'yes' if killed else 'no'} "
        f"completed={'no' if why or killed else 'yes'} rows_acknowledged={ledger.lines() if ledger else 0} "
        f"anon_peak_MiB={sampler.anon >> 20 if sampler else '?'} "
        f"highest_current_MiB={sampler.top >> 20 if sampler else '?'} at_it: {at_top}")
    if why or killed:
        say(f"FILL_STOPPED arm={ARM} job={JOB} fill={n}: {why or 'killed'} (node: {state})")
        say(share.node_log(60))
        say(f"KERNEL since the limit proof, fill {n}, whole:\n{report}")
    clear(segments)
    return not (why or killed)


def main():
    built = os.environ.get("BUILT_SHA")
    say(f"BUILD {built}, image {sh('docker', 'image', 'inspect', '-f', '{{.Id}}', 'vellev:build').strip()}")
    if built != share.BUILD:
        say(f"the built commit is {built}, not {share.BUILD}")
        sys.exit(1)
    say(f"HOST kernel {os.uname().release}")
    share.stub_answers()
    done = [one_fill(n) for n in range(1, FILLS + 1)]
    sys.exit(0 if all(done) else 1)


try:
    main()
except Stopped as e:
    say(f"SETUP failed: {e}")
    sys.exit(1)
