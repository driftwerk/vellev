"""DW-1160: rows whose content is known from their number, and the backups the node makes by itself."""
import datetime, http.client, json, random, subprocess, time

from common import *
from node import *
from clients import mp
from compare import stored

_pool = []


def made(n):
    """Row n's vector, the same in every process."""
    if not _pool:
        _pool.extend(vector(f"sched{k}") for k in range(400))
    r = random.Random(n)
    return [round(r.uniform(-1, 1), 4) for _ in range(8)] + _pool[n % 400][8:]


def append(port, first, end, rate, batch, acked, done):
    """Upserts rows first..end in order, never one twice, until told to stop."""
    n, began = first, time.time()
    while n < end and not done.is_set():
        time.sleep(max(0, began + (n - first) / rate - time.time()))
        rows = [{"op": "upsert", "collection": "notes", "id": oid(i), "properties": {"text": words(i)},
                 "vector": made(i)} for i in range(n, min(n + batch, end))]
        ask(port, "POST", "/v1/tenants/one/changes", {"changes": rows}, tries=600)
        n += len(rows)
        acked.value = n


class Writer:
    def __init__(self, port, first, rate, rows=10**7, batch=50):
        self.done, self.acked = mp.Event(), mp.Value("q", first)
        self.job = mp.Process(target=append, args=(port, first, first + rows, rate, batch, self.acked, self.done),
                              daemon=True)
        self.job.start()

    def finish(self):
        self.done.set()
        self.job.join(700)
        if self.job.exitcode != 0:
            raise NoResult(f"the writer ended with {self.job.exitcode}")
        return self.acked.value


def stamp(text):
    return datetime.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def completed(tenant="one"):
    """The backups the node's log says it made: id and when it said so."""
    log = subprocess.run(["docker", "logs", Now.node], capture_output=True, text=True)
    found = []
    for line in (log.stdout + log.stderr).splitlines():
        try:
            entry = json.loads(line)
            fields = entry["fields"]
            if fields.get("message") == "backed up" and fields.get("tenant") == tenant:
                found.append((fields["backup"], stamp(entry["timestamp"])))
        except (ValueError, KeyError, TypeError):
            continue
    return found


def listed(port):
    return {b["id"]: b for b in ask(port, "GET", "/v1/tenants/one/backups")["backups"]}


def counted(mport):
    """The node's own count of backup failures and of tenants overdue."""
    text = metrics(mport)
    if "vellev_backups_overdue" not in text:
        return None
    def total(name):
        return sum(float(l.rsplit(" ", 1)[1]) for l in text.splitlines() if l.startswith(name))
    return {"failures": total("vellev_backup_failures_total"), "overdue": total("vellev_backups_overdue")}


def backup_files():
    return {key: size for key, size, _ in stored("vellev-backups")}


def wait_for(port, sampler, since, within, writer=None, acks=None, files=None):
    """The first backup of tenant one begun after `since`, waited for `within` seconds. None if none came."""
    end = time.time() + within
    while time.time() < end:
        if Now.plant and time.time() - (end - within) > 30:
            say(f"SABOTAGE: {Now.plant} planted")
            if Now.plant == "kill":
                sh("docker", "kill", Now.node)
            else:
                sh("docker", "update", "--memory", "64m", "--memory-swap", "64m", Now.node)
            Now.plant = None
            time.sleep(10)
        if not running():
            state = json.loads(sh("docker", "inspect", "-f", "{{json .State}}", Now.node))
            last = sampler.samples[-1][0] if sampler.samples else 0
            say(f"  THE NODE DIED: exit={state['ExitCode']} oom_killed={state['OOMKilled']} events={sampler.events} "
                f"highest unreclaimable in its last minute={sampler.highest(since=last - 60)}MiB "
                f"rows written={writer.acked.value if writer else None}")
            raise RuntimeError("the node died")
        if writer:
            acks.append((time.time(), writer.acked.value))
        done = completed()
        if done:
            known = listed(port)
            for ident, at in done:
                if ident in known and stamp(known[ident]["taken_at"]) > since:
                    taken = stamp(known[ident]["taken_at"])
                    time.sleep(5)
                    before = sampler.median(taken - 60, taken)
                    highest = sampler.highest(since=taken, until=at + 5)
                    out = {"id": ident, "taken": taken, "done": at, "seconds": round(at - taken, 1),
                           "files": known[ident]["files"], "position": known[ident]["position"],
                           "before_mib": before, "highest_mib": highest, "adds_mib": highest - before}
                    if files is not None:
                        now = backup_files()
                        new = now.keys() - files.keys()
                        out["copied_mib"] = round(sum(now[k] for k in new) / MIB)
                        files.clear()
                        files.update(now)
                    return out
        time.sleep(1)
    return None
