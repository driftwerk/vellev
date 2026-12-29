"""The filling node 1 stage of share.py, alone, three times a job, with A's segment
folder on a loop mount (LOOP) or on the volume like the rest (PLAIN).

fill.py ARM JOB    (image tagged vellev:build; the settings are test values)

Each fill starts from empty volumes and a new database, and has one FILL_RESULT
line, also when it was not run. After a kill the kernel's whole report is printed.
"""
import os, subprocess, sys, time, traceback

ARM, JOB = sys.argv[1], int(sys.argv[2])
assert ARM in ("LOOP", "PLAIN")
sys.argv = ["share.py", "R", str(JOB)]  # the rows of job JOB, the same in both arms

import share
from share import say, sh, sql

FILLS = 3
KEYS = ("anon", "file", "file_dirty", "file_writeback", "file_mapped", "slab")
STARTED, SAID = set(), set()  # fills whose node was started, and whose line is out


class Stopped(BaseException):
    """A fill ended early. Not an Exception: nothing on the way up may catch it."""


def stop_fill(why):
    raise Stopped(why)


# Where share.py would end the job, end this fill instead.
share.fill_problem = share.finding = share.void = stop_fill


class Sampler(share.Sampler):
    """share.py's readings; memory.stat at the highest memory.current, and each
    of its figures' own highest."""

    def __init__(self):
        self.top, self.at_top, self.most = 0, {}, {}
        super().__init__()

    def run(self):
        while not self.done.is_set():
            try:
                with open(f"{self.base}/memory.current") as f:
                    current = int(f.read())
                stat = self.fields("memory.stat")
                read_at = time.monotonic()
                now = {key: int(stat[key]) for key in KEYS}
                self.read += 1
                for key, value in now.items():
                    self.most[key] = max(self.most.get(key, 0), value)
                self.anon = max(self.anon, now["anon"])
                self.window = max(self.window, now["anon"])
                if current >= self.top:  # of equal readings, the latest
                    self.top, self.at_top = current, now
                self.oom_kills = max(self.oom_kills, int(self.fields("memory.events")["oom_kill"]))
                if self.oom_kills:
                    self.noticed = self.noticed or time.monotonic()
                else:  # read before the events that show no kill
                    self.seen = (read_at, stat)
                with open(f"{self.base}/memory.peak") as f:
                    self.peak = max(self.peak, int(f.read()))
            except (OSError, KeyError, ValueError):
                pass
            self.done.wait(0.02)


share.Sampler = Sampler


def one_line(why):
    return " ".join(str(why).split())[:600]


def no_line_yet(n, why):
    """The line of a fill that has no figures."""
    if n not in SAID:
        SAID.add(n)
        word = "no_result" if n in STARTED else "not_run"
        say(f"FILL_RESULT arm={ARM} job={JOB} fill={n} {word} completed=no exit=- why={one_line(why)}")


def kernel():
    return sh("sudo", "dmesg", check=False)


def clear(segments):
    """Nothing of an earlier fill is left, and the host's page cache is dropped."""
    sh("docker", "rm", "-f", "node", "control", check=False)
    if segments:
        if subprocess.run(["sudo", "mountpoint", "-q", segments]).returncode == 0:
            sh("sudo", "umount", segments)
        sh("sudo", "rm", "-f", share.FROZEN)
    for volume in ("data", "models", "modeldata"):
        sh("docker", "volume", "rm", "-f", volume)
    sql("drop database if exists base with (force)")
    sh("sudo", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches")


def model(n):
    """The node that downloads the model, before the filling node. A kill of it
    is its own report, never a killed fill. Whether the fill may go on."""
    why = None
    try:
        share.volumes("data", "models")
        share.fetch_model()
    except (Stopped, Exception) as e:
        why = str(e)
    report = kernel()
    killed = "oom-kill:" in report or (share.node_exists() and share.oom_killed())
    if not killed and why is None:
        return True
    if killed:
        say(f"MODEL_KILLED arm={ARM} job={JOB} fill={n}: the model-download node was killed for memory")
    else:
        say(f"MODEL_FAILED arm={ARM} job={JOB} fill={n}: {one_line(why)}")
    if share.node_exists():
        say(share.node_log(60))
    say(f"KERNEL since fill {n} began, whole:\n{report}")
    no_line_yet(n, "the model-download node was killed" if killed else why)
    return False


def one_fill(n):
    say(f"FILL_START arm={ARM} job={JOB} fill={n} at {share.now()}")
    ledger, sampler, segments = None, None, None
    why, node_id = "", ""
    clear(None)  # so that the first fill starts as the others do
    sh("sudo", "dmesg", "-C")
    if not model(n):
        clear(None)
        return False
    try:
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
        STARTED.add(n)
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
    report = kernel()
    killed = bool(sampler and sampler.oom_kills)
    killed = killed or any("oom-kill:" in line and node_id and node_id in line for line in report.splitlines())
    status, code = "none", "-"
    if share.node_exists():
        killed = killed or share.oom_killed()
        status, code = share.inspect("{{.State.Status}} {{.State.ExitCode}}").split()
        if status not in ("exited", "dead"):
            code = "-"  # a node still up, or never started, has none
    if n not in STARTED and not killed:
        no_line_yet(n, why)
    else:
        if not why and not killed and code != "0":
            why = f"exit code {code} after docker stop"
        completed = not why and not killed
        top, most = (sampler.at_top, sampler.most) if sampler else ({}, {})
        at_top, own = (" ".join(f"{key}_MiB={of[key] >> 20}" if key in of else f"{key}_MiB=-" for key in KEYS)
                       for of in (top, most))
        SAID.add(n)
        say(f"FILL_RESULT arm={ARM} job={JOB} fill={n} killed={'yes' if killed else 'no'} "
            f"completed={'yes' if completed else 'no'} exit={code} "
            f"rows_acknowledged={ledger.lines() if ledger else 0} "
            f"anon_peak_MiB={sampler.anon >> 20 if sampler else '-'} "
            f"highest_current_MiB={sampler.top >> 20 if sampler else '-'} at_it: {at_top} own_max: {own}")
    if why or killed:
        say(f"FILL_STOPPED arm={ARM} job={JOB} fill={n}: {one_line(why or 'killed')} (node: {status} exit={code})")
        if share.node_exists():
            say(share.node_log(60))
        say(f"KERNEL since it was last cleared, fill {n}, whole:\n{report}")
    clear(segments)
    return not (why or killed)


def set_up():
    built = os.environ.get("BUILT_SHA")
    say(f"BUILD {built}, image {sh('docker', 'image', 'inspect', '-f', '{{.Id}}', 'vellev:build').strip()}")
    if built != share.BUILD:
        stop_fill(f"the built commit is {built}, not {share.BUILD}")
    say(f"HOST kernel {os.uname().release}")
    share.stub_answers()


def main():
    """Every fill gets its line: one that fails to set up or to clean up leaves
    those after it not run."""
    broken, done = None, []
    try:
        set_up()
    except (Stopped, Exception) as e:
        say(traceback.format_exc())
        broken = f"setup failed: {e}"
    for n in range(1, FILLS + 1):
        if broken:
            no_line_yet(n, broken)
            done.append(False)
            continue
        try:
            done.append(one_fill(n))
        except (Stopped, Exception) as e:
            say(traceback.format_exc())
            say(f"KERNEL at the failure of fill {n}, whole:\n{kernel()}")
            broken = f"fill {n} failed in setup, reading or cleanup: {e}"
            no_line_yet(n, broken)
            done.append(False)
    sys.exit(0 if all(done) else 1)


main()
