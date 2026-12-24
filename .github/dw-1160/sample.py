"""DW-1160: memory the node can't give back, read once a second from its cgroup."""
import os, statistics, threading, time

from common import *


def unreclaimable(stat):
    """Anonymous, shared and socket memory, and all the kernel holds but what it can reclaim."""
    if "kernel" in stat:
        kernel = stat["kernel"] - stat["slab_reclaimable"]
    else:
        kernel = sum(stat[k] for k in ("slab_unreclaimable", "kernel_stack", "pagetables", "percpu"))
    return stat["anon"] + stat["shmem"] + stat["sock"] + kernel


def keyed(path):
    with open(path) as f:
        return {k: int(v) for k, v in (line.split() for line in f)}


class Sampler(threading.Thread):
    """Reads the node's cgroup every `every` seconds."""

    def __init__(self, every=1.0):
        super().__init__(daemon=True)
        self.every, self.began = every, time.time()
        ident = sh("docker", "inspect", "-f", "{{.Id}}", Now.node)
        self.dir = f"/sys/fs/cgroup/system.slice/docker-{ident}.scope"
        if not os.path.exists(f"{self.dir}/memory.stat"):
            raise NoResult(f"no cgroup at {self.dir}")
        self.samples, self.events, self.peak, self.done = [], {}, 0, threading.Event()
        self.start()
        Now.sampler = self

    def run(self):
        due = time.time()
        while not self.done.is_set():
            try:
                stat = keyed(f"{self.dir}/memory.stat")
                events = keyed(f"{self.dir}/memory.events")
                with open(f"{self.dir}/memory.peak") as f:
                    peak = int(f.read())
            except OSError:
                break  # the container is gone
            self.samples.append((time.time(), unreclaimable(stat) / MIB, stat["anon"] / MIB))
            self.events, self.peak = events, peak / MIB
            due += self.every
            self.done.wait(max(0, due - time.time()))

    def finish(self):
        self.done.set()
        self.join()

    def covered(self):
        """Whether it read all along: up to now, with no more than one in ten missed."""
        wanted = (time.time() - self.began) / self.every
        return bool(self.samples) and time.time() - self.samples[-1][0] < 5 and len(self.samples) > 0.9 * wanted

    def highest(self, column=1, since=0, until=float("inf")):
        found = [s[column] for s in self.samples if since <= s[0] <= until]
        if not found:
            raise NoResult("no memory sample in the window")
        return round(max(found))

    def median(self, since, until):
        found = [s[1] for s in self.samples if since <= s[0] <= until]
        if len(found) < 30 / self.every:
            raise NoResult(f"{len(found)} memory samples in the window")
        return round(statistics.median(found))
