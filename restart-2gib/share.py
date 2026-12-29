"""Kill a 2 GiB node with rows of one tenant waiting to be saved, beside saved rows
of it and of a second tenant, start it again, and send it reads and a write.

share.py CELL JOB    (image tagged vellev:build; the settings are test values)

CELL R: read both tenants, a text-only write that loads a local model, read both.
CELL W: the text-only write first, then read both.

One fill a job; each of its starts is from a fresh copy of what the fill left.
TEST says which test the job is, its rule fixed in rules.py:
  drain     cell W with merges on: how long a stopped merge takes to end.
  together  no merge; after the restart a write to a and a read of b at once.
Unset, the restarted node builds no merge and the cells run as above. Every start
is scored (see `verdict`). Nothing is uploaded: what is needed is printed.
"""
import base64, concurrent.futures, datetime, hashlib, http.client, json, os, random, shutil, struct, subprocess, sys
import threading, time, traceback, urllib.error, urllib.request, uuid

import embed
import rules

BUILD = "a41dda1f3895f7f1a1daf3f645e7d20845d223a3"
BASE, METRICS = "http://127.0.0.1:58152", "http://127.0.0.1:58153"

# The node under test, and the node the rows are checked on.
NODE_GB, CHECK_GB, CPUS = 2, 8, 3
NODE_BYTES = NODE_GB << 30
MEMORY_MB, LOCAL_MODELS = 512, 1
# For the restarted node only: freed pages go back at once, and jemalloc says
# at its start what it was set to.
ALLOCATOR = "_RJEM_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0,confirm_conf:true"
DECAY = ("dirty_decay_ms", "muzzy_decay_ms")
# For the restarted node only: a merge may hold half of one byte, so none is built.
NO_MERGES = "VELLEV_MERGE_BUILD_BYTES=1"
# Read after each step, and again just before the node is removed: the first two
# must read 0 for a start to be measured, the last says whether a was let go.
MERGE_FIGURES = ("vellev_merge_build_largest_bytes", "vellev_merges_ended_total", "vellev_tenants_let_go_total")
TEST = os.environ.get("TEST", "")
assert TEST in ("", "drain", "together", "speed")  # speed.py imports this file
DRAINING, DRAIN_EVERY = "vellev_merge_draining_bytes", 0.1
# Printed after each step, for information: no score reads them.
TOLD = ("vellev_allocator_allocated_bytes", "vellev_allocator_resident_bytes", "vellev_local_models_loaded")

# Pass limits. Each step is timed from its own first request.
STARTS = 3
READY_WITHIN, READ_WITHIN, WRITE_WITHIN, CHECK_WITHIN = 60, 60, 120, 600
ANON_LINE_MIB = 1741  # 85 % of 2 GiB
WATCH, LEASE_WAIT = 30, 35
GAP_LIMIT = 1.0  # seconds without a memory reading: the start is not measured
FAULT_LOOKS = 3  # looks in a row that show a fault outside the node

# The fill. Under 384 MiB can wait: under 256, and then one write of at most 128.
ROWS_B, ROWS_A, FILL_ROWS, FILL_FLUSH_ROWS = 80_000, 40_000, 5_000, 5_000
STEP_ROWS, STEP_TO_MIB, SMALL_ROWS, UNDER_MIB, BOUND_MIB = 1000, 235, 250, 247, 256
LAST_ROWS = 14_000  # weighed at about 119 MiB
LEAST_WAITING_MIB = 340
FROZEN, FROZEN_SIZE = "/mnt/restart-segment.img", "4G"
SETUP_TRIES = 5
LEAST_FREE_BYTES = 1 << 30

LOCAL_MODEL = "BAAI/bge-base-en-v1.5"
LOCAL_DIMS = 768
TEXT_CHARS = embed.TEXT_CHARS
TENANTS = {"a": 1, "b": 2}
COLLECTIONS = (("a", "docs"), ("a", "notes"), ("b", "docs"))
NOTE_ID = str(uuid.UUID(int=(3 << 64) + 1))
RESULT_NAMES = 200  # ids printed of those missing, extra or different

CELL, JOB = sys.argv[1], int(sys.argv[2])
assert CELL in ("R", "W")
# A rehearsal of the harness: never on the branch of the real run.
REHEARSAL = (os.environ.get("REHEARSAL") == "1"
             and os.environ.get("GITHUB_REF_NAME") == "scratch/restart-2gib-rehearsal-2")
RESTARTED_GB = CHECK_GB if REHEARSAL else NODE_GB
STARTS_HERE = 1 if REHEARSAL else STARTS
TEMP = os.environ.get("RUNNER_TEMP", "/tmp")
WORDS = [f"w{i}" for i in range(20000)]

# Whether the node under test has been killed and started again yet: what goes
# wrong before that voids the job.
RESTARTED = False


def now(at=None):
    return time.strftime("%H:%M:%S", time.gmtime(at))


def say(line):
    print(line, flush=True)


def sh(*args, check=True):
    got = subprocess.run(args, capture_output=True, text=True)
    if check and got.returncode:
        raise RuntimeError(f"{args}: {got.returncode}: {got.stderr}")
    return got.stdout


def node_log(lines=60):
    got = subprocess.run(["docker", "logs", "--tail", str(lines), "node"], capture_output=True, text=True)
    return got.stdout + got.stderr


def kernel_lines():
    said, why = dmesg()
    if why:
        say(f"KERNEL lines not read, or not all of them, at {now()}: {why}")
    return [line for line in said.splitlines()
            if any(w in line.lower() for w in ("oom-kill", "out of memory", "killed process"))]


# ---- the report of a kill for memory ---------------------------------------------

# The containers named "node" made so far, the last the one now there, and the
# control's of the limit proof; the sampler of each node; the reports printed.
NODE_IDS, CONTROL_IDS, SAMPLERS, PRINTED = [], [], {}, set()
# What a kill's memory breakdown names, from memory.stat.
BREAKDOWN = ("anon", "file", "kernel", "sock")
# The kernel's log, read with a time limit that root's own timeout can enforce.
DMESG = ("timeout", "-k", "5", "30", "dmesg")
# The lines printed as they are where a kill is known and no whole report found.
RAW_LINES = 400
WHOLE = "whole (its landmarks were found, which does not show that every line is there)"


def dmesg():
    """What dmesg gave, and None or why that is not the kernel's whole log."""
    try:
        got = subprocess.run(["sudo", "-n", *DMESG], capture_output=True, text=True, errors="replace")
    except Exception as e:
        return "", f"dmesg could not be run: {e}"
    why = None
    if got.returncode in (124, 137, -9):  # 137 and -9: it had to be force-killed
        why = f"dmesg did not finish within its time limit of {DMESG[3]} s (exit {got.returncode})"
    elif got.returncode:
        why = f"dmesg exited {got.returncode}: {got.stderr.strip()[:300]}"
    elif not got.stdout.strip():
        why = "dmesg gave nothing"
    return got.stdout, why


def read_kernel():
    """The kernel's log and None, or None and why it could not be read."""
    text, why = dmesg()
    return (None, why) if why else (text, None)


def say_unread(after):
    """Say so if the kernel's log cannot be read, kill or none. Never raises."""
    try:
        why = read_kernel()[1]
        if why:
            say(f"KERNEL REPORT not read at {now()}, after {after}: {why}")
    except Exception as e:
        say(f"KERNEL REPORT: whether the log can be read after {after} could not be asked: {e!r}")


def oom_reports(text):
    """Each kill's report in the kernel's log: its lines, from "invoked
    oom-killer" to "Killed process", and what is wrong with it, or None."""
    reports, open_, named = [], None, None
    for line in text.splitlines():
        if "invoked oom-killer" in line:
            if open_:
                reports.append((open_, "cut short: no 'Killed process' line before the next report"))
            open_, named = [line], None
            continue
        if "oom-kill:" in line:
            named = line
        if open_ is not None:
            open_.append(line)
            if "Killed process" in line:
                reports.append((open_, None))
                open_, named = None, None
        elif "Killed process" in line:
            reports.append(([named, line] if named else [line],
                            "its start, the 'invoked oom-killer' line, is not in the log"))
            named = None
    if open_:
        reports.append((open_, "cut short: the log ends before its 'Killed process' line"))
    missing = (("the call trace", ("Call Trace",)), ("the memory figures", ("memory: usage", "Mem-Info")),
               ("the memory table", ("Memory cgroup stats", "Mem-Info")), ("the task list", ("Tasks state",)),
               ("the 'oom-kill:' line", ("oom-kill:",)))
    checked = []
    for lines, wrong in reports:
        absent = [name for name, marks in missing if not any(mark in line for line in lines for mark in marks)]
        if absent:
            wrong = "; ".join(filter(None, [wrong, "missing " + ", ".join(absent)]))
        checked.append((lines, wrong))
    return checked


def whose(lines):
    """The containers a report's killed task may be in: the lines naming the
    cgroup of the task, or of the memory limit that was met."""
    named = [line.split("task_memcg=", 1)[1] for line in lines if "oom-kill:" in line and "task_memcg=" in line]
    return named or [line for line in lines if "Memory cgroup stats for" in line]


def report_kill(stage, sampler=None, killed=False, last=False):
    """If the node now there was killed for memory, print the kernel's whole
    report of it and what it held. With no whole report of it, the log's last
    lines are printed too. At the job's `last` word a log that cannot be read is
    said, kill or none. Never raises, and judges nothing."""
    try:
        node = NODE_IDS[-1] if NODE_IDS else None
        sampler = sampler or SAMPLERS.get(node)
        killed = killed or bool(sampler and sampler.oom_kills)
        if not killed:
            try:
                killed = node_exists() and oom_killed()
            except Exception as e:
                say(f"KILL REPORT ({stage}): whether the node was killed for memory could not be asked: {e}")
        text, why = read_kernel()
        mine, unnamed = [], []
        for lines, wrong in oom_reports(text) if text else []:
            named = whose(lines)
            if node and any(node in line for line in named):
                mine.append((lines, wrong))
            elif not named and not any("task=python," in line or "(python)" in line or "python invoked oom-killer" in line
                                       or any(control in line for control in CONTROL_IDS) for line in lines):
                unnamed.append((lines, wrong))
        if not killed and not mine:
            if last and why:
                say(f"KERNEL REPORT not read at {now()}, no kill of the node seen: {why}")
            return
        key = (node, tuple(wrong for _, wrong in mine), len(unnamed), why)
        if key in PRINTED:
            return
        PRINTED.add(key)
        say(f"KILL REPORT ({stage}) at {now()}: node container {node or 'unknown'}")
        if why:
            say(f"KERNEL REPORT not read: {why}")
        elif not mine:
            say("KERNEL REPORT not found: no report in the kernel's log names this node's cgroup"
                + ("" if node else ", whose id is not known"))
        for lines, wrong in mine:
            say(f"KERNEL REPORT of the node, {'INCOMPLETE: ' + wrong if wrong else WHOLE}:\n" + "\n".join(lines))
        for lines, wrong in unnamed:
            say(f"KERNEL REPORT naming no cgroup, so NOT shown to be the node's ({wrong or WHOLE}):\n"
                + "\n".join(lines))
        if text and not any(wrong is None for _, wrong in mine):
            say(f"LAST {RAW_LINES} KERNEL LINES, raw and unsorted, possibly including the control's kill:\n"
                + "\n".join(text.splitlines()[-RAW_LINES:]))
        say(held_at_kill(sampler))
    except Exception as e:
        say(f"KILL REPORT ({stage}) failed: {e!r}")


def held_at_kill(sampler):
    """The node's memory at its sampler's last reading before the kill."""
    if not sampler:
        return "MEMORY AT KILL not read: no sampler ran for this node"
    if not sampler.seen:
        return "MEMORY AT KILL not read: the sampler got no reading of memory.stat before the kill"
    at, stat = sampler.seen
    noticed, by = sampler.noticed, "the sampler, from memory.events"
    if noticed is None:
        noticed, by = time.monotonic(), "this report: the sampler saw no kill"
    said = []
    for name in BREAKDOWN:
        value = stat.get(name, "")
        said.append(f"{name}={int(value) // 1024}KiB" if value.isdigit() else
                    f"{name}=MISSING(not in memory.stat)" if name not in stat else f"{name}=UNREADABLE({value!r})")
    clock = now(time.time() - (time.monotonic() - at))
    return (f"MEMORY AT KILL: {' '.join(said)}, read at {clock} (monotonic {at:.3f}), "
            f"{noticed - at:.2f} s before the kill was noticed ({by})")


def watch_node(stage):
    """A sampler for a node the driver does not otherwise sample, or None."""
    try:
        return Sampler()
    except Exception as e:
        say(f"MEMORY ({stage}): no sampler could be started: {e}")
        return None


def watched(stage, sampler):
    """Stop such a sampler, and report a kill of its node."""
    if sampler:
        sampler.done.set()
        sampler.thread.join()
    report_kill(stage, sampler)


def end(kind, why):
    say(f"{kind} (cell {CELL}, job {JOB}) at {now()}: {why}")
    say(f"::error title={kind} ({CELL}, job {JOB})::{' '.join(why.split())[:900]}")
    report_kill("at the end of the job", last=True)
    say(node_log())
    say("KERNEL lines naming a kill, unsorted and possibly the control's:\n" + "\n".join(kernel_lines()[-20:]))
    sys.exit(1)


# Whether the driver itself stopped or killed the node now there.
STOPPED_BY_US = False
# The watch on faults outside the node, once it runs.
OUTSIDE = None


def void(why):
    exists = node_exists()
    status, code = inspect("{{.State.Status}} {{.State.ExitCode}}").split() if exists else ("none", "-")
    exited = status in ("exited", "dead")
    say(f"NODE at the void: exists={exists} exited={exited} exit_code={code if exited else '-'} "
        f"stopped_by_the_driver={STOPPED_BY_US}")
    if exists and oom_killed():
        finding(f"the node was killed for memory: {why}")
    if exited and not STOPPED_BY_US:
        time.sleep(5)  # long enough for three looks
        also = ""
        if OUTSIDE and OUTSIDE.faults:
            first, gone, what = OUTSIDE.faults[0]
            also = f"; an outside fault was also recorded: {what}, begun at {now(first)}"
            also += f", over at {now(gone)}" if gone else ""
        finding(f"the node exited by itself with code {code}, not for memory: {why}{also}")
    end("VOID", why)


def finding(why):
    """The node was killed for memory, or crashed, before the restart: never void."""
    end("FINDING, the cell cannot pass", why)


def node_exists():
    return bool(sh("docker", "ps", "-a", "-q", "--filter", "name=^node$").strip())


def inspect(what, name="node"):
    return sh("docker", "inspect", "-f", what, name).strip()


def running(name="node"):
    return inspect("{{.State.Running}}", name) == "true"


def oom_killed(name="node"):
    return inspect("{{.State.OOMKilled}}", name) == "true"


def fill_problem(why):
    if node_exists() and oom_killed():
        finding(why)
    void(why)


class Outside:
    """Faults outside the node: a neighbour gone or the disk full, and when."""

    def __init__(self):
        self.faults = []  # [first of the looks, the first good look after, why]
        self.done = threading.Event()
        threading.Thread(target=self.run, daemon=True).start()

    def run(self):
        looks, since = 0, None
        while not self.done.is_set():
            why, looked = None, time.time()
            for name in ("pg", "embed"):
                got = subprocess.run(["docker", "inspect", "-f", "{{.State.Running}}", name],
                                     capture_output=True, text=True)
                if got.stdout.strip() != "true":
                    why = f"the {name} container is not running"
            if shutil.disk_usage("/").free < LEAST_FREE_BYTES:
                why = "the disk is full"
            if why:
                looks, since = looks + 1, since or looked
                if looks == FAULT_LOOKS:
                    self.faults.append([since, None, why])
                    say(f"OUTSIDE FAULT at {now()}, seen {FAULT_LOOKS} looks in a row: {why}")
            else:
                if looks >= FAULT_LOOKS:
                    self.faults[-1][1] = looked
                    say(f"OUTSIDE FAULT over at {now()}")
                looks, since = 0, None
            self.done.wait(1)

    def during(self, began, failed_at):
        """A fault that began by `failed_at`, and either after `began` or was
        still there then: why, or None."""
        for first, gone, why in self.faults:
            if first <= failed_at and (gone is None or gone > began):
                return why
        return None


def call(method, path, body=None, timeout=600, base=BASE):
    """The status, 0 for no answer, the body and the Retry-After."""
    headers = {"authorization": "Bearer dev-key", "content-type": "application/json",
               "x-vellev-request": str(uuid.uuid4())}
    req = urllib.request.Request(base + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read(), None
    except urllib.error.HTTPError as e:
        return e.code, e.read(), e.headers.get("retry-after")
    except Exception as e:  # a node dying mid-answer raises more than OSError
        return 0, repr(e).encode(), None


def gauge(name, label=""):
    status, said, _ = call("GET", "/metrics", timeout=5, base=METRICS)
    if status != 200:
        return None
    values = [float(line.rsplit(" ", 1)[1]) for line in said.decode().splitlines()
              if line.split("{")[0].split(" ")[0] == name and label in line]
    return int(sum(values)) if values else None


def create(database, gb=NODE_GB, volume="data", extra=(), test_settings=True):
    """A node of this build. `test_settings` off for the node that only checks."""
    sh("docker", "rm", "-f", "node", check=False)
    settings = [f"VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/{database}",
                "VELLEV_STORE=file:///data/store", "VELLEV_CACHE_DIR=/data/cache", "VELLEV_API_KEYS=dev-key",
                "VELLEV_EMBEDDING_URLS=http://embed:8000", "VELLEV_METRICS_LISTEN=0.0.0.0:9464", *extra]
    if test_settings:
        settings += [f"VELLEV_MEMORY_MB={MEMORY_MB}", f"VELLEV_LOCAL_MODELS={LOCAL_MODELS}"]
    made = sh("docker", "create", "--name", "node", "--network", "prove", f"--memory={gb}g", f"--memory-swap={gb}g",
       f"--cpus={CPUS}", "-p", "127.0.0.1:58152:8080", "-p", "127.0.0.1:58153:9464",
       "-v", f"{volume}:/data", "-v", "models:/var/lib/vellev/models",
       *[a for s in settings for a in ("-e", s)], "vellev:build")
    NODE_IDS.append(made.strip() or None)
    limits = inspect("{{.HostConfig.Memory}} {{.HostConfig.MemorySwap}}")
    if limits != f"{gb << 30} {gb << 30}":
        raise RuntimeError(f"the container's limits are {limits}")


class Sampler:
    """The node's memory, read from its cgroup on the host, often."""

    def __init__(self):
        self.base = f"/sys/fs/cgroup/system.slice/docker-{inspect('{{.Id}}')}.scope"
        self.anon = self.window = self.peak = self.oom_kills = self.read = 0
        self.over_at = None
        self.last, self.gap = time.monotonic(), 0.0
        # The last reading of memory.stat before any kill, and when one was seen.
        self.seen = self.noticed = None
        SAMPLERS[NODE_IDS[-1] if NODE_IDS else None] = self
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def fields(self, name):
        with open(f"{self.base}/{name}") as f:
            return dict(line.split() for line in f)

    def run(self):
        while not self.done.is_set():
            try:
                stat = self.fields("memory.stat")
                anon = int(stat["anon"])
                self.read += 1
                read_at = time.monotonic()
                self.gap, self.last = max(self.gap, read_at - self.last), read_at
                self.anon = max(self.anon, anon)
                self.window = max(self.window, anon)
                if anon >> 20 > ANON_LINE_MIB and not self.over_at and not REHEARSAL:
                    self.over_at = time.time()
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

    def figures(self):
        return (f"anon_peak={self.anon >> 20}MiB anon_peak_of_step={self.window >> 20}MiB "
                f"memory_peak={self.peak >> 20}MiB oom_kill={self.oom_kills}")

    def stop(self):
        ran = running()
        self.done.set()
        self.thread.join()
        if ran:  # a stretch at the end with no reading, the node still up
            self.gap = max(self.gap, time.monotonic() - self.last)
        if not self.read:
            self.gap = float("inf")


def start():
    global STOPPED_BY_US
    STOPPED_BY_US = False
    sh("docker", "start", "node")
    return Sampler()


def ready(seconds, began=None):
    began = began or time.time()
    while time.time() - began < seconds:
        if call("GET", "/health/ready", timeout=5)[0] == 200:
            return True
        if not running():
            return False
        time.sleep(0.1)
    return False


def inside(command):
    return sh("docker", "run", "--rm", "-u", "0", "-v", "data:/data", "-v", "snap:/snap",
              "--entrypoint", "sh", "vellev:build", "-c", command)


def sql(said):
    return sh("docker", "exec", "pg", "psql", "-q", "-t", "-v", "ON_ERROR_STOP=1", "-U", "vellev", "-d", "postgres",
              "-c", said)


# ---- rows, and the ledger of those acknowledged -------------------------------


def text(tenant, n):
    """Exactly TEXT_CHARS characters, of this row alone."""
    rng = random.Random(f"{JOB}:{tenant}:{n}")
    words, size = [f"row {tenant} {n:07d}"], 13
    while size < TEXT_CHARS:
        words.append(WORDS[rng.randrange(len(WORDS))])
        size += len(words[-1]) + 1
    got = " ".join(words)[:TEXT_CHARS]
    got = got[:-1] + "x" if got.endswith(" ") else got
    assert len(got) == TEXT_CHARS
    return got


def row_id(tenant, n):
    return str(uuid.UUID(int=(TENANTS[tenant] << 64) + n + 1))


PACKED = {}


def vector_bytes(body):
    i = embed.index_of(body)
    if i not in PACKED:
        PACKED[i] = struct.pack(f"<{embed.DIMS}f", *embed.values(i))
    return PACKED[i]


def digest(properties, vector):
    said = json.dumps(properties, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    return hashlib.sha256(said + vector).hexdigest()


class Ledger:
    """The rows acknowledged, on the runner's disk, outside all the node has."""

    def __init__(self, path, copy_of=None):
        self.path = path
        if copy_of:
            shutil.copyfile(copy_of.path, path)
            self.rows = {key: dict(rows) for key, rows in copy_of.rows.items()}
        else:
            open(path, "w").close()
            self.rows = {key: {} for key in COLLECTIONS}

    def add(self, tenant, collection, rows):
        with open(self.path, "a") as f:
            for id, hashed in rows:
                f.write(json.dumps([tenant, collection, id, hashed]) + "\n")
                self.rows[tenant, collection][id] = hashed
            f.flush()
            os.fsync(f.fileno())

    def lines(self):
        with open(self.path) as f:
            return sum(1 for _ in f)


def docs_write(tenant, first, count):
    """The request for `count` new rows, and what the ledger is to hold of them."""
    changes, rows = [], []
    for n in range(first, first + count):
        properties = {"body": text(tenant, n)}
        id = row_id(tenant, n)
        changes.append({"op": "upsert", "collection": "docs", "id": id, "properties": properties})
        rows.append((id, digest(properties, vector_bytes(properties["body"]))))
    return json.dumps({"changes": changes}).encode(), rows


def post(tenant, body, timeout=150):
    return call("POST", f"/v1/tenants/{tenant}/changes", body, timeout)


def taken(tenant, first, count, ledger):
    """Send a write of the fill until it is taken."""
    body, rows = docs_write(tenant, first, count)
    for _ in range(100):
        status, said, _ = post(tenant, body)
        if status == 200:
            ledger.add(tenant, "docs", rows)
            return
        said = said.decode(errors="replace")[:300]
        if status not in (429, 503) or not running():
            fill_problem(f"a write to tenant {tenant} was answered {status}: {said}")
        time.sleep(3)
    fill_problem(f"a write to tenant {tenant} was still refused after 100 tries: {said}")


def waiting_now():
    """The rows and MiB waiting to be saved, as the node says."""
    rows, held = gauge("vellev_unflushed_rows"), gauge("vellev_unflushed_bytes")
    if rows is None or held is None:
        fill_problem("the node does not say what is waiting to be saved")
    return rows, held / (1 << 20)


def settled(seconds=300):
    """Wait until nothing waits and no tenant has a flush or merge due."""
    began = time.time()
    while time.time() - began < seconds:
        if gauge("vellev_unflushed_rows") == 0 and gauge("vellev_tenants_unsettled") == 0:
            return
        if not running():
            break
        time.sleep(0.5)
    fill_problem(f"not all flushed and settled: {waiting_now()} waiting, "
                 f"{gauge('vellev_tenants_unsettled')} tenants unsettled")


# ---- setup before the fill ------------------------------------------------------


def volumes(*names):
    for volume in names:
        sh("docker", "volume", "create", volume)
        sh("docker", "run", "--rm", "-u", "0", "-v", f"{volume}:/v", "--entrypoint", "chown", "vellev:build",
           "10001:10001", "/v")


def collection(tenant, name, embedding):
    schema = {"name": name, "properties": [{"name": "body", "data_type": "text", "searchable": True}],
              "embedding": dict(embedding, properties=["body"])}
    status, said, _ = call("PUT", f"/v1/tenants/{tenant}/collections/{name}", json.dumps(schema).encode())
    if status >= 300 or status == 0:
        raise RuntimeError(f"collection {tenant}/{name}: {status} {said[:300]}")


STUB = {"provider": "http", "url": "http://embed:8000", "model": "fake", "dimensions": embed.DIMS}
LOCAL = {"provider": "local", "model": LOCAL_MODEL, "dimensions": LOCAL_DIMS}


def tenant(name):
    status, said, _ = call("PUT", f"/v1/tenants/{name}")
    if status >= 300 or status == 0:
        raise RuntimeError(f"tenant {name}: {status} {said[:300]}")


def note_request(body):
    change = {"op": "upsert", "collection": "notes", "id": NOTE_ID, "properties": {"body": body}}
    return json.dumps({"changes": [change]}).encode()


def fetch_model():
    """A node of its own, alone at 2 GiB, downloads the model into its volume.
    Its peak is the reference for the model alone."""
    why = "?"
    for attempt in range(1, SETUP_TRIES + 1):
        sampler = None
        try:
            sh("docker", "rm", "-f", "node", check=False)
            sh("docker", "volume", "rm", "-f", "modeldata")
            sql("drop database if exists modeldb with (force)")
            sql("create database modeldb")
            volumes("modeldata")
            create("modeldb", volume="modeldata")
            sampler = start()
            if not ready(300):
                raise RuntimeError("the node did not become ready")
            tenant("m")
            collection("m", "notes", LOCAL)
            began = time.time()
            while True:
                status, said, _ = post("m", note_request("a first text, for the model to be fetched"))
                if status == 200:
                    break
                if status not in (429, 503) or time.time() - began > 600:
                    raise RuntimeError(f"the write was answered {status}: {said[:300]}")
                time.sleep(5)
            time.sleep(10)
            sampler.stop()
            say(f"MODEL REFERENCE, a node alone with the model: {sampler.figures()}")
            report_kill("the model's node", sampler)
            sh("docker", "rm", "-f", "node")
            return
        except Exception as e:
            why = str(e)
            if node_exists() and oom_killed():
                finding(f"the node that fetched the model was killed for memory: {why}")
            state = inspect("{{.State.Status}} {{.State.ExitCode}}") if node_exists() else "none"
            say(f"SETUP try {attempt}, the model was not downloaded: {why} (node: {state})\n{node_log(20)}")
            time.sleep(20)
    sh("docker", "rm", "-f", "node", check=False)
    void(f"the model was not downloaded: {why}")


def stub_answers():
    probe = ("import urllib.request as u; u.urlopen(u.Request('http://127.0.0.1:8000/embed', "
             "data=b'{\"inputs\":[\"row x\"]}', headers={'content-type':'application/json'}), timeout=5).read()")
    for _ in range(60):
        if subprocess.run(["docker", "exec", "embed", "python", "-c", probe], capture_output=True).returncode == 0:
            return
        time.sleep(1)
    void("the stub embedder does not answer")


def limit_proof():
    """That the memory limit is in force, on the filling node and by a control."""
    max_ = sh("docker", "exec", "node", "cat", "/sys/fs/cgroup/memory.max").strip()
    swap = sh("docker", "exec", "node", "cat", "/sys/fs/cgroup/memory.swap.max").strip()
    metric = gauge("vellev_cgroup_memory_max_bytes")
    sh("docker", "rm", "-f", "control", check=False)
    hungry = "import time; held = [bytearray(b'a' * (64 << 20)) for _ in range(40)]; time.sleep(5)"
    got = subprocess.run(["docker", "run", "--name", "control", f"--memory={NODE_GB}g", f"--memory-swap={NODE_GB}g",
                          f"--cpus={CPUS}", "python:3-slim", "python", "-c", hungry], capture_output=True, text=True)
    killed = oom_killed("control")
    try:
        CONTROL_IDS.append(inspect("{{.Id}}", "control"))
    except Exception as e:
        say(f"PROOF the control's container id could not be read: {e}")
    say(f"PROOF memory.max={max_} memory.swap.max={swap} vellev_cgroup_memory_max_bytes={metric} "
        f"control_of_2.5GiB: exit={got.returncode} OOMKilled={killed}")
    sh("docker", "rm", "-f", "control")
    if (max_, swap, metric, got.returncode, killed) != (str(NODE_BYTES), "0", NODE_BYTES, 137, True):
        void("a proof of the memory limit is wrong")


# ---- the fill -------------------------------------------------------------------


def files_of_a(data):
    """Name, size and hash of A's segment and manifest files, unfinished uploads
    (names holding `#`) left out."""
    listed = sh("sudo", "sh", "-c",
                f"cd '{data}/store/a/0' && find segment manifest -type f ! -name '*#*' -exec sh -c "
                "'for f; do echo \"$f $(stat -c %s \"$f\") $(sha256sum < \"$f\")\"; done' sh {} +")
    return sorted(listed.splitlines())


def say_segments(data, after):
    for name in ("b", "a"):
        sizes = sh("sudo", "sh", "-c", f"find '{data}/store/{name}/0/segment' -type f ! -name '*#*' "
                   "-printf '%s\\n' 2>/dev/null || true").split()
        say(f"FILL segments after {after}: tenant {name}: {len(sizes)} files, {sum(map(int, sizes))} bytes")


def fill():
    """Fill, freeze, take the backlog, kill, and save: the ledger, what waited."""
    global STOPPED_BY_US
    volumes("data", "snap", "models")
    fetch_model()
    data = sh("docker", "volume", "inspect", "-f", "{{.Mountpoint}}", "data").strip()
    segments = f"{data}/store/a/0/segment"
    # Mounted before the filling node is made, and until the backlog is taken.
    sh("sudo", "mkdir", "-p", segments)
    sh("sudo", "truncate", "-s", FROZEN_SIZE, FROZEN)
    sh("sudo", "mkfs.ext4", "-q", "-F", FROZEN)
    sh("sudo", "mount", "-o", "loop", FROZEN, segments)
    sh("sudo", "rmdir", f"{segments}/lost+found")
    sh("sudo", "chown", "-R", "10001:10001", f"{data}/store")
    sql("create database base")
    ledger = Ledger(f"{TEMP}/ledger.jsonl")

    # Filling node 1: the flushed rows.
    create("base", extra=[f"VELLEV_FLUSH_ROWS={FILL_FLUSH_ROWS}"])
    sampler = start()
    if not ready(300):
        fill_problem("filling node 1 did not become ready")
    limit_proof()
    for name in TENANTS:
        tenant(name)
    collection("a", "docs", STUB)
    collection("a", "notes", LOCAL)
    collection("b", "docs", STUB)
    for name, total in (("b", ROWS_B), ("a", ROWS_A)):
        for first in range(0, total, FILL_ROWS):
            taken(name, first, FILL_ROWS, ledger)
            settled()
            say_segments(data, f"{first + FILL_ROWS} rows of {name}")
    say(f"FILL flushed: resident {gauge('vellev_tenants_resident_bytes')} bytes; {sampler.figures()}")
    if oom_killed() or not running():
        fill_problem("filling node 1 did not stay up")
    STOPPED_BY_US = True
    sh("docker", "stop", "-t", "60", "node")
    sampler.stop()
    if oom_killed():
        finding("filling node 1 was killed for memory as it stopped")

    # Filling node 2, default settings: the backlog. No request to A before the freeze.
    create("base")
    sampler = start()
    if not ready(300):
        fill_problem("filling node 2 did not become ready")
    settled()
    at_freeze = files_of_a(data)
    say("FILL A's files at the freeze:\n" + "\n".join(at_freeze))
    sh("sudo", "fsfreeze", "-f", segments)
    frozen = True
    try:
        acknowledged, mib = 0, 0.0

        def write(count):
            nonlocal acknowledged, mib
            taken("a", ROWS_A + acknowledged, count, ledger)
            acknowledged += count
            rows, mib = waiting_now()
            say(f"FILL backlog: {acknowledged} rows acknowledged, {rows} rows, {mib:.1f} MiB waiting")
            if rows != acknowledged:
                fill_problem(f"{acknowledged} rows acknowledged and {rows} waiting: the backlog drained")

        while mib < STEP_TO_MIB:
            write(STEP_ROWS)
        while mib < UNDER_MIB:
            write(SMALL_ROWS)
        if mib >= BOUND_MIB:
            fill_problem(f"{mib:.1f} MiB waiting before the last write, past the bound of {BOUND_MIB}")
        write(LAST_ROWS)
        # One more, sent once: the node is to refuse it, at its bound.
        names = "vellev_writes_held_for_memory_total", "vellev_writes_held_at_memory_line_total"
        counted = tuple(map(gauge, names))
        status, said, _ = post("a", docs_write("a", ROWS_A + acknowledged, STEP_ROWS)[0])
        after = tuple(map(gauge, names))
        say(f"FILL the write past the bound: {status} {said[:300]}; held_for_memory, held_at_memory_line "
            f"{counted} then {after}")
        if status != 429 or None in counted + after or after[0] <= counted[0] or after[1] != counted[1]:
            fill_problem("the node did not refuse the next write at its bound on unflushed rows")
        rows, mib = waiting_now()
        if rows != acknowledged or mib < LEAST_WAITING_MIB:
            fill_problem(f"{rows} of {acknowledged} rows, {mib:.1f} MiB waiting, where {LEAST_WAITING_MIB} MiB "
                         "or more was to wait")
        if oom_killed() or not running():
            fill_problem("filling node 2 did not stay up")
        say(f"FILL still frozen, before the kill: {rows} rows, {mib:.1f} MiB waiting; {sampler.figures()}")
        # SIGKILL, and only then thaw: a thread hung on the frozen filesystem ends
        # as it leaves the kernel and runs nothing more.
        pid = inspect("{{.State.Pid}}")
        if not running():
            fill_problem("the node was no longer running before the hard stop")
        STOPPED_BY_US = True
        sh("sudo", "kill", "-KILL", pid)
        sh("sudo", "fsfreeze", "-u", segments)
        frozen = False
        until = time.time() + 120
        while running() or os.path.exists(f"/proc/{pid}"):
            if time.time() > until:
                void(f"the hard stop was not delivered: process {pid} had not gone 120 s after the thaw")
            time.sleep(0.2)
        sampler.stop()
        code = inspect("{{.State.ExitCode}}")
        if oom_killed():
            finding("filling node 2 was killed for memory")
        if code != "137":
            void(f"the hard stop was not delivered: the node's exit code is {code}")
        say(f"FILL thawed, process {pid} has gone, exit {code}; {sampler.figures()}")
    finally:
        if frozen:
            sh("sudo", "fsfreeze", "-u", segments, check=False)

    for folder in ("segment", "manifest"):
        sh("sudo", "find", f"{data}/store/a/0/{folder}", "-type", "f", "-name", "*#*", "-delete")
    changed = set(at_freeze) ^ set(files_of_a(data))
    if changed:
        void("segment or manifest files changed after the freeze:\n" + "\n".join(sorted(changed)[:50]))
    # Onto the runner's own disk, as ordinary files of the node's user.
    out = f"{TEMP}/segments-out"
    sh("sudo", "mkdir", "-p", out)
    sh("sudo", "cp", "-a", f"{segments}/.", out)
    sh("sudo", "umount", segments)
    sh("sudo", "cp", "-a", f"{out}/.", segments)
    sh("sudo", "chown", "-R", "10001:10001", segments)
    sh("sudo", "rm", "-rf", out, FROZEN)
    if set(at_freeze) ^ set(files_of_a(data)):
        void("the segment files were not copied back as they were")

    expected = ROWS_B + ROWS_A + acknowledged
    if ledger.lines() != expected or sum(map(len, ledger.rows.values())) != expected:
        void(f"the ledger is incomplete: {ledger.lines()} lines where {expected} rows were acknowledged")
    inside("cp -a /data/. /snap/")
    sql("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'base'")
    sql("create database snap_db template base")
    say(f"STATE OK (cell {CELL}, job {JOB}): {expected} rows acknowledged, {rows} waiting, {mib:.1f} MiB")
    time.sleep(LEASE_WAIT)  # past the lease the node held as it was killed
    return ledger, acknowledged


# ---- the starts -----------------------------------------------------------------


def restore():
    sh("docker", "rm", "-f", "node", check=False)
    inside("find /data -mindepth 1 -delete && cp -a /snap/. /data/")
    sql("drop database if exists base with (force)")
    sql("create database base template snap_db")
    subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", shell=True, check=True)


def until_200(ask, limit):
    """Ask until a 200 within `limit` of the first request: a 429 or 503 is sent
    again after its Retry-After, anything else ends it."""
    began, tries = time.time(), []
    while time.time() - began < limit:
        sent = time.time()
        status, said, retry_after = ask(limit - (sent - began))
        tries.append(f"{status}@{sent - began:.1f}s+{time.time() - sent:.1f}s"
                     + (f" retry-after={retry_after}" if retry_after else ""))
        if status == 200:
            return time.time() - began <= limit, tries
        say(f"  {status} {said[:200]}")
        if status not in (429, 503):
            break
        time.sleep(max(0, min(float(retry_after or 1), limit - (time.time() - began))))
    return False, tries


def read_both(ids, ledger, names=("a", "b")):
    def one(name):
        path = f"/v1/tenants/{name}/collections/docs/objects/{ids[name]}?vector_format=base64"
        answered = []

        def ask(left):
            answered[:] = call("GET", path, timeout=left)
            return tuple(answered)

        ok, tries = until_200(ask, READ_WITHIN)
        if answered and answered[0] in (200, 404):
            found = "missing"
            if answered[0] == 200:
                try:
                    found = judge("docs", 200, answered[1], ledger.rows[name, "docs"][ids[name]])
                except (ValueError, KeyError, TypeError):
                    found = "different"
            if found != "same":
                say(f"WRONG CONTENT: tenant {name}, row {ids[name]} is {found}")
                ok = False
                tries.append("WRONG CONTENT")
        return ok, f"{name}: {', '.join(tries)}"

    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        got = list(pool.map(one, names))
    return all(ok for ok, _ in got), "; ".join(said for _, said in got)


def text_write(n, ledger, maybe):
    """The text-only write, which loads the local model."""
    body = f"a note after restart {n} of job {JOB}, to be embedded by the node itself"
    request = note_request(body)
    ok, tries = until_200(lambda left: post("a", request, left), WRITE_WITHIN)
    row = (NOTE_ID, digest({"body": body}, b""))
    if any(t.startswith("200@") for t in tries):
        ledger.add("a", "notes", [row])
    else:
        maybe["a", "notes"] = dict([row])
    return ok, ", ".join(tries)


def together(ids, ledger, write, first):
    """The write to a and the read of b, sent at the same moment. `first` is told
    whether each got 200 on its first try."""
    barrier, sent = threading.Barrier(2), {}

    def one(name, step):
        barrier.wait()
        sent[name] = time.time()
        return step()

    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        written = pool.submit(one, "write", write)
        read = pool.submit(one, "read", lambda: read_both(ids, ledger, ("b",)))
        (write_ok, write_said), (read_ok, read_said) = written.result(), read.result()
    say(f"TOGETHER sent {abs(sent['write'] - sent['read']) * 1000:.1f} ms apart")
    first.append(write_said.startswith("200@") and read_said.startswith("b: 200@"))
    return write_ok and read_ok, f"write: {write_said}; read {read_said}"


class Draining:
    """What stopped merges still hold, read often."""

    def __init__(self):
        self.samples, self.done = [], threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        while not self.done.is_set():
            began = time.time()
            try:
                held = gauge(DRAINING)
            except ValueError:
                held = None
            if held is not None:
                self.samples.append((time.time(), held))
            self.done.wait(max(0, DRAIN_EVERY - (time.time() - began)))

    def stop(self):
        self.done.set()
        self.thread.join()


def first_stop(log):
    """When the node first logged "a merge is stopped", or None."""
    for line in (log or "").splitlines():
        if "a merge is stopped" in line:
            try:
                stamp = json.loads(line[line.index("{"):])["timestamp"]
                return datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()
            except (ValueError, KeyError):
                return None
    return None


def memory_failure(sampler):
    if sampler.oom_kills or oom_killed():
        return "killed"
    if not running():
        return f"exited, not for memory (code {inspect('{{.State.ExitCode}}')})"
    if sampler.anon >> 20 > ANON_LINE_MIB and not REHEARSAL:
        return f"over {ANON_LINE_MIB} MiB but alive ({sampler.anon >> 20} MiB)"
    return None


# ---- the check, on a node with room ---------------------------------------------


CHECKING = []  # the check node's sampler, until it is stopped

KEPT = threading.local()


def get_row(tenant_, collection_, id):
    """GET a row on a connection kept for this thread: one for each of some
    hundred thousand rows would run the host out of ports."""
    for last in (False, True):
        if not hasattr(KEPT, "conn"):
            KEPT.conn = http.client.HTTPConnection("127.0.0.1", 58152, timeout=60)
        try:
            KEPT.conn.request("GET", f"/v1/tenants/{tenant_}/collections/{collection_}/objects/{id}"
                              "?vector_format=base64", headers={"authorization": "Bearer dev-key"})
            r = KEPT.conn.getresponse()
            return r.status, r.read()
        except Exception as e:
            KEPT.conn.close()
            del KEPT.conn
            if last:
                return 0, repr(e).encode()


def judge(collection_, status, said, hashed):
    """"same", "missing", "different" or "unread"."""
    if status == 404:
        return "missing"
    if status != 200:
        return "unread"
    row = json.loads(said)
    vector = base64.b64decode(row.get("vector_base64") or "")
    if collection_ == "notes":  # the node's own vector: there, and of its size
        if len(vector) != 4 * LOCAL_DIMS:
            return "different"
        vector = b""
    return "same" if digest(row["properties"], vector) == hashed else "different"


def asked_again(ask, deadline):
    """For a row or a count on the check node: ask again after 1 s on no answer,
    429 or 503, until `deadline`."""
    while True:
        answer = ask()
        if answer[0] not in (0, 429, 503) or time.time() + 1 >= deadline:
            return answer
        time.sleep(1)


def listed_ids(tenant_, collection_, deadline):
    after, ids = None, []
    while time.time() < deadline:
        page = {"limit": 1000, **({"after": after} if after else {})}
        status, said, _ = call("POST", f"/v1/tenants/{tenant_}/collections/{collection_}/list",
                               json.dumps(page).encode(), 120)
        if status != 200:
            break
        got = json.loads(said)
        ids += [row["id"] for row in got["objects"]]
        after = got.get("next")
        if not after:
            return ids
    return None


def check(ledger, maybe):
    """Every acknowledged row by id and content, one tenant at a time, and each
    collection's exact count: "ok", "data wrong" or "check failed"."""
    deadline = time.time() + CHECK_WITHIN
    create("base", gb=CHECK_GB, test_settings=False)
    sh("docker", "start", "node")
    CHECKING.append(watch_node("the check"))
    if not ready(CHECK_WITHIN):
        say(f"CHECK the node did not become ready\n{node_log(20)}")
        return "check failed"
    wrong, unfinished = False, False
    for name, coll in COLLECTIONS:
        expected, unsure = ledger.rows[name, coll], maybe.get((name, coll), {})

        def one(item):
            id, hashed = item
            if time.time() > deadline:
                return id, "unread"
            return id, judge(coll, *asked_again(lambda: get_row(name, coll, id), deadline), hashed)

        with concurrent.futures.ThreadPoolExecutor(16) as pool:
            found = dict(pool.map(one, expected.items()))
            unsure_found = dict(pool.map(one, unsure.items()))
        missing = [id for id, what in found.items() if what == "missing"]
        different = [id for id, what in {**found, **unsure_found}.items() if what == "different"]
        unread = sum(what == "unread" for what in {**found, **unsure_found}.values())
        status, said, _ = asked_again(
            lambda: call("POST", f"/v1/tenants/{name}/collections/{coll}/count", b"{}", 120), deadline)
        count = json.loads(said)["count"] if status == 200 else None
        right = len(expected) + sum(what in ("same", "different") for what in unsure_found.values())
        extra = []
        if count is not None and count != right:
            ids = listed_ids(name, coll, deadline)
            if ids is None:
                unfinished = True
            else:
                extra = sorted(set(ids) - set(expected) - set(unsure))
        say(f"CHECK {name}/{coll}: acknowledged={len(expected)} unsure={len(unsure)} count={count} "
            f"count_expected={right} missing={len(missing)} extra={len(extra)} different={len(different)} "
            f"unread={unread}")
        for kind, ids in (("missing", missing), ("extra", extra), ("different", different)):
            if ids:
                say(f"CHECK {name}/{coll} {kind}, the first {RESULT_NAMES} of {len(ids)}: {ids[:RESULT_NAMES]}")
        wrong = wrong or bool(missing or extra or different) or (
            count is not None and count != right
            and not any(what == "unread" for what in unsure_found.values()))
        unfinished = unfinished or bool(unread) or count is None
        # The check has to be able to fail: a row held to a wrong hash is found so.
        if expected and not unread and not missing:
            id = next(iter(expected))
            if judge(coll, *asked_again(lambda: get_row(name, coll, id), deadline), "0" * 64) != "different":
                say(f"CHECK {name}/{coll}: a wrong hash was not told apart")
                unfinished = True
    if wrong:
        return "data wrong"
    if unfinished or time.time() > deadline:
        say(node_log(20))
        return "check failed"
    return "ok"


def require_no_decay(n):
    """The node's whole log must say both decay times were set to 0, and no later
    line may set either to anything else. A line not there yet is waited for,
    up to 5 s; another value is not. If not shown, the job ends here, before any
    request: not measured."""
    since, waited = None, 0.0
    while True:
        got = subprocess.run(["docker", "logs", "node"], capture_output=True, text=True, errors="replace")
        last, said = {}, []
        for line in (got.stdout + got.stderr).splitlines():
            key, _, value = line.partition("Set conf value: ")[2].partition(":")
            if key in DECAY:
                last[key] = value.strip()
                said.append(line)
        wrong = [key for key in DECAY if last.get(key) != "0"]
        other = any(value != "0" for value in last.values())
        if other or not (wrong or got.returncode) or waited >= 5:
            break
        since = since or time.time()
        time.sleep(0.1)
        waited = time.time() - since
    say(f"ALLOCATOR start={n}: waited {waited:.1f}s; "
        + ("\n".join(["the node's log says:", *said]) if said else "no line on decay"))
    if got.returncode or wrong:
        why = f"not shown to be at 0 by the node's log: {', '.join(wrong) or 'the log could not be read'}"
        say(f"RESULT cell={CELL} job={JOB} start={n} score=[NOT MEASURED: {why}] data=not checked memory=[not judged]")
        end("NOT MEASURED", why)


def merge_figures(n, when):
    """The three figures now, each summed over its labels, None if not read."""
    got = tuple(gauge(name) for name in MERGE_FIGURES)
    let_go = " ".join(f"{reason}={gauge(MERGE_FIGURES[2], f'reason={chr(34)}{reason}{chr(34)}')}"
                      for reason in ("idle", "budget", "hard_line"))
    say(f"MERGES start={n} {when}: " + " ".join(f"{name}={value}" for name, value in zip(MERGE_FIGURES, got))
        + f" (let go by reason: {let_go})")
    return got


def whole_log():
    """All the node has logged, or None if it could not be read."""
    got = subprocess.run(["docker", "logs", "node"], capture_output=True, text=True, errors="replace")
    return None if got.returncode else got.stdout + got.stderr


def a_let_go(log, readings):
    """"yes": a line says the hard line let a go. "unnamed": a tenant was let go,
    and no line says which. "no". "unknown": not every reading was had."""
    if log and any("let go of a tenant at the memory line" in line and '"tenant":"a"' in line
                   for line in log.splitlines()):
        return "yes"
    counts = [reading[2] for reading in readings]
    if any(counts):
        return "unnamed"
    return "no" if counts and None not in counts else "unknown"


def verdict(*, killed, over_line, readings, expected, log, answered, gap, data, wrong_content, void):
    """One start's score, "over", "measured" or "not measured", why, and whether
    a row was lost or wrong, which is a failure whatever the memory.

    `readings` holds what `merge_figures` gave, `expected` how many it should:
    one a step and one before the node was removed. `log` is the node's whole
    log, or None."""
    lost = data == "data wrong" or wrong_content
    stopped = log is not None and "a merge is stopped" in log
    built = stopped or any(largest or ended for largest, ended, _ in readings)
    # Killed, or over at any time, counts as over unless a merge is shown to have
    # been built: a reading that is missing does not excuse it.
    if (killed or over_line) and not built:
        return "over", "killed" if killed else "over the line", lost
    why = []
    if built:
        why.append("a merge was built or stopped")
    if len(readings) < expected or any(None in reading for reading in readings):
        why.append("a reading is missing")
    if log is None:
        why.append("the node's log was not read")
    if not answered:
        why.append("not every step ran and was answered rightly")
    if gap > GAP_LIMIT:
        why.append(f"{gap:.3f} s without a memory reading")
    if data not in ("ok", "data wrong"):
        why.append("the rows were not checked")
    if void:
        why.append(f"a fault outside the node: {void}")
    return ("not measured" if why else "measured"), "; ".join(why), lost


def one_start(n, fill_ledger, backlog, outside):
    start_began = time.time()
    try:
        restore()
        ledger, maybe = Ledger(f"{TEMP}/ledger-{n}.jsonl", copy_of=fill_ledger), {}
        ids = {"a": row_id("a", ROWS_A + backlog - 1), "b": row_id("b", 0)}
        before = len(kernel_lines())
        create("base", gb=RESTARTED_GB, extra=[ALLOCATOR] if TEST == "drain" else [ALLOCATOR, NO_MERGES])
        began = time.time()
        sampler = start()
    except (RuntimeError, subprocess.CalledProcessError, OSError):
        until = time.time() + 15
        fault = outside.during(start_began, time.time())
        while not fault and time.time() < until:
            time.sleep(1)
            fault = outside.during(start_began, time.time())
        # A node that has run may have been killed or have crashed: never void.
        ran = node_exists() and (oom_killed() or inspect("{{.State.Status}}") != "created")
        if not fault or ran:
            raise
        say(f"{'REHEARSAL' if REHEARSAL else 'RESULT'} cell={CELL} job={JOB} start={n} "
            f"score=[not measured: a fault outside the node: {fault}] data=not checked memory=[not run]")
        say_unread(f"failed start {n}")
        return "not measured", False, "unknown"
    failures, failed_at = [], None

    def fail(why):
        nonlocal failed_at
        failures.append(why)
        failed_at = failed_at or time.time()

    came = ready(READY_WITHIN, began)
    say(f"STEP start={n} ready={came} after={time.time() - began:.1f}s {sampler.figures()}")
    if came:
        require_no_decay(n)
    else:
        fail(f"not ready within {READY_WITHIN} s")
    if memory_failure(sampler):
        fail(f"ready: {memory_failure(sampler)}")
    if not failures:
        say(f"STEP start={n} copies opened before the first request: "
            f"{gauge('vellev_tenant_opens_total', 'kind=' + chr(34) + 'copy' + chr(34))}")
    reads = ("read", lambda: read_both(ids, ledger))
    write = ("text write", lambda: text_write(n, ledger, maybe))
    steps = [reads, write, ("read again", reads[1])] if CELL == "R" else [write, reads]
    first_try = []
    if TEST == "together":
        steps = [("write and read together", lambda: together(ids, ledger, write[1], first_try))]
    readings, answered, wrong_content, draining = [], 0, False, None
    for name, step in steps:
        if failures:
            say(f"STEP start={n} {name}: not run")
            continue
        sampler.window = 0
        if TEST == "drain" and name == "read":  # b's load
            draining = Draining()
        sent = time.time()
        ok, said = step()
        time.sleep(0.5)
        say(f"STEP start={n} {name}: ok={ok} seconds={time.time() - sent:.1f} tries=[{said}] {sampler.figures()} "
            f"running={running()} OOMKilled={oom_killed()} exit={inspect('{{.State.ExitCode}}')}")
        answered += bool(ok)
        wrong_content = wrong_content or "WRONG CONTENT" in said
        if not ok:
            fail(f"{name}: WRONG CONTENT" if "WRONG CONTENT" in said
                 else f"{name}: not answered rightly within its limit")
        if memory_failure(sampler):
            fail(f"{name}: {memory_failure(sampler)}")
        say(f"METRICS start={n} {name}: " + " ".join(f"{metric}={gauge(metric)}" for metric in TOLD))
        readings.append(merge_figures(n, name))
    until = time.time() + WATCH
    while time.time() < until and running():
        time.sleep(1)
    watch_ended, died = time.time(), not running()
    if draining:
        draining.stop()
    # The memory result is recorded and sampling stopped before anything else.
    sampler.stop()  # first, so that the last reading is judged too
    memory = memory_failure(sampler)
    say(f"MEMORY start={n}: {memory or ('not judged' if REHEARSAL else 'within the limit')}; {sampler.figures()}")
    if memory and not any(memory in f for f in failures):
        fail(f"after the steps: {memory}")
    say(f"SAMPLES start={n}: {sampler.read} readings, longest gap {sampler.gap:.3f} s")
    if sampler.over_at and failed_at:
        failed_at = min(failed_at, sampler.over_at)
    ledger_ok = ledger.lines() == sum(map(len, ledger.rows.values()))
    say(f"LOG start={n}, the end of the node's log:\n{node_log(200)}")
    if failures or not ledger_ok:
        say("KERNEL start={}:\n{}".format(n, "\n".join(kernel_lines()[before:])))
    report_kill(f"start {n}", sampler)
    readings.append(merge_figures(n, "before the node is removed"))
    log = whole_log()
    killed = bool(sampler.oom_kills) or oom_killed()
    sh("docker", "rm", "-f", "node")
    data = check(ledger, maybe) if ledger_ok else "check failed"
    if data != "ok":
        fail(data)
    fault = outside.during(start_began, failed_at) if failures else None
    if CHECKING:  # after the failure and any outside fault are settled: it waits
        watched(f"start {n}, the check", CHECKING.pop())
    if failures:
        say_unread(f"failed start {n}")
    proven = data == "data wrong" or any(
        f == "killed" or f.endswith((": killed", "WRONG CONTENT")) for f in failures)  # never void
    score, why, lost = verdict(
        killed=killed, over_line=not REHEARSAL and sampler.anon >> 20 > ANON_LINE_MIB, readings=readings,
        expected=len(steps) + 1, log=log, answered=answered == len(steps), gap=sampler.gap, data=data,
        wrong_content=wrong_content, void=None if proven else fault)
    let_go = a_let_go(log, readings)
    if TEST == "together" and (killed or sampler.anon >> 20 > ANON_LINE_MIB):
        score = "over"  # whatever else the start shows
    elif TEST == "together" and score == "measured" and first_try != [True]:
        score, why = "not measured", "the write and the read did not each get 200 on their first try"
    if TEST == "together":
        say("JUDGE " + json.dumps({"test": TEST, "job": JOB, "start": n, "score": score, "lost": lost}))
    if TEST == "drain":
        samples = draining.samples if draining else []
        kind, value = rules.drain_start(first_stop(log), samples, watch_ended, died)
        say(f"DRAIN start={n}: {kind} {value}; {len(samples)} readings, "
            f"largest {max((held for _, held in samples), default=None)}")
        say("JUDGE " + json.dumps({"test": TEST, "job": JOB, "start": n, "kind": kind, "value": value}))
    margin = "" if REHEARSAL else f" margin={(NODE_BYTES - sampler.anon) >> 20}MiB"
    say(f"{'REHEARSAL' if REHEARSAL else 'RESULT'} cell={CELL} job={JOB} start={n} "
        f"score=[{score}{': ' + why if why else ''}{'; LOST OR WRONG ROW' if lost else ''}] data={data} "
        f"memory=[{memory or ('not judged' if REHEARSAL else 'within')}] anon_peak={sampler.anon >> 20}MiB{margin} "
        f"a_let_go={let_go} failures=[{'; '.join(failures)}]")
    if let_go != "no":
        say(f"LETGO cell={CELL} job={JOB} start={n} reported apart: a_let_go={let_go} score={score}")
    return score, lost, let_go


def main():
    global RESTARTED, OUTSIDE
    built = os.environ.get("BUILT_SHA")
    say(f"BUILD {built}, image {sh('docker', 'image', 'inspect', '-f', '{{.Id}}', 'vellev:build').strip()}")
    if built != BUILD:
        void(f"the built commit is {built}, not {BUILD}")
    if REHEARSAL:
        say(f"REHEARSAL: one start, the restarted node at {RESTARTED_GB} GiB, the {ANON_LINE_MIB} MiB line not judged")
    stub_answers()
    outside = OUTSIDE = Outside()
    ledger, backlog = fill()
    if outside.faults:
        void(f"a fault outside the node before the restart: {outside.faults[0][2]}")
    RESTARTED = True
    scores = [one_start(n, ledger, backlog, outside) for n in range(1, STARTS_HERE + 1)]
    over, measured, unmeasured = (sum(score == kind for score, _, _ in scores)
                                  for kind in ("over", "measured", "not measured"))
    lost = sum(row_lost for _, row_lost, _ in scores)
    apart = [f"{n}:{let_go}:{score}" for n, (score, _, let_go) in enumerate(scores, 1) if let_go != "no"]
    say(f"{'REHEARSAL' if REHEARSAL else 'TALLY'} cell={CELL} job={JOB} starts={len(scores)} measured={measured} "
        f"over={over} not_measured={unmeasured} lost_or_wrong_row={lost} a_let_go_apart=[{' '.join(apart)}]")
    if TEST == "drain" and not lost:  # the memory scores are not this test's
        say(f"DONE cell {CELL} job {JOB} (drain): {len(scores)} starts read; rules.py gives the verdict over all 12")
        return
    if measured != STARTS_HERE or lost:
        say(f"{'REHEARSAL ' if REHEARSAL else ''}{'FAIL' if over or lost else 'TALLY no result,'} "
            f"cell {CELL} job {JOB}")
        sys.exit(1)
    if REHEARSAL:
        say("REHEARSAL OK, not a result")
    else:
        say(f"PASS cell {CELL} job {JOB}: {STARTS} starts of one fill measured, none over, no row lost")


if __name__ == "__main__":  # fill.py imports the functions above
    try:
        main()
    except SystemExit:
        raise
    except Exception:
        say(traceback.format_exc())
        if not RESTARTED:
            fill_problem("the driver or the runner failed")
        end("FAIL, the driver failed after the restart", traceback.format_exc()[-600:])
