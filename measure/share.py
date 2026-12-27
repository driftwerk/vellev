"""DW-1214 scratch: kill a 2 GiB node holding one tenant, with rows waiting to
be saved, start it again, and send a read and then a write.

share.py CASE JOB    (images tagged vellev:merge, #366 with #348; vellev:main;
and vellev:base, #348 alone)

The state: little or nothing saved, and as much waiting as the node lets in.
CASE read: after the restart, a read and then a write.
CASE warm: the node warms a copy from its warm list, then a write.

The state is made once per job by vellev:base and every start is from a copy of
it, so every image starts from the same kill: a job is one kill, however many
starts it makes of it. Only starts of vellev:merge can fail the job on what they
do; the others are information. A state that is not made is no result, and fails
the job.

A read or warm-up step the node is killed for memory in is a known gap left for
#381: the write is "not tested". One that gets no answer while the node stays up
fails. A write step passes if the node is not killed, answers it within 240 s and
lacks no confirmed row; only ever told to try again for all of it fails. A death
that is not for memory fails.
"""
import concurrent.futures, http.client, json, os, random, re, subprocess, sys, threading, time, urllib.error
import urllib.request, uuid

BASE, METRICS = "http://127.0.0.1:58152", "http://127.0.0.1:58153"
PAIRS = 3
# New rows, to the share: large writes, then small ones for what is left. A row
# flushed is charged about 2,490 bytes, so 512 MiB is about 216,000 of them;
# one that refuses nothing by MOST_ROWS (about 710 MiB) is a finding.
FILL_ROWS = (5000, 1000)
MOST_ROWS, SAID_EVERY_ROWS = 300_000, 25_000
# Rows changed and left waiting, a write at a time. A changed row waits, and is
# weighed, at about 8,700 bytes, its vector whole; it adds about 6,200 to the
# live rows, its old 2,490 no longer counted. A change may take the live rows a
# twelfth past the share (42.7 MiB on 512) and no further: past that it is
# refused, and the refusal asks for a flush, which empties what waits. So
# TAIL_WRITES of TAIL_ROWS: 6,000 rows, about 49 MiB waiting, the last weighed
# at most 37 MiB past a full share. A node also flushes early past 128 MiB
# waiting, so no write is sent that would take it past CEILING_MIB. Less than
# LEAST_WAITING_MIB at the kill is no state.
TAIL_WRITES, TAIL_ROWS = 12, 500
STEP_MIB, CEILING_MIB, EARLY_FLUSH_MIB, LEAST_WAITING_MIB = 5, 115, 128, 40
ASKED_ROWS = 10
ANSWERED_WITHIN = 240
# The backlog case. The node refuses a write once what it holds unflushed has
# reached an eighth of its memory, 256 MiB (unflushed.rs:643, memory.rs:66),
# and weighs what is held before the write, not with it: so the most that waits
# is just under 256 MiB and then one write, itself at most a sixteenth, 128 MiB
# (memory.rs:69, lib.rs:1780): under 384 MiB. A node flushes early past 128 MiB,
# so flushes are made to hang: the filesystem under the tenant's segment folder
# is frozen. The log is written beside it and goes on.
BACKLOG_STEP_ROWS, BACKLOG_STEP_UNDER_MIB, BOUND_MIB = 1000, 247, 256
BACKLOG_LAST_ROWS = 14_500  # weighed at about 120 MiB of the 128
# Less than this waiting at the kill is no state: a backlog that drained.
LEAST_BACKLOG_MIB = 340
FROZEN = "/mnt/dw1214-segment.img"

CASE, JOB = sys.argv[1], int(sys.argv[2])
assert CASE in ("read", "warm")
IMAGES = ("merge", "main", "base")
# The list a warming node reads, naming the tenant as only read: the killed
# node's own list marks it written, and such a tenant is not warmed.
WARM_LIST = '[{"tenant":"t0","wrote":false}]'
NODE_MIB = 2048
rng = random.Random(JOB)
WORDS = [f"w{i}" for i in range(20000)]


def sh(*args, check=True):
    got = subprocess.run(args, capture_output=True, text=True)
    if check and got.returncode:
        sys.exit(f"{args}: {got.returncode}: {got.stderr}")
    return got.stdout


def call(method, path, body=None, timeout=600, base=BASE):
    headers = {"authorization": "Bearer dev-key", "content-type": "application/json",
               "x-vellev-request": str(uuid.uuid4())}
    req = urllib.request.Request(base + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except Exception as e:  # a node dying mid-answer raises more than OSError
        return 0, repr(e).encode()


def text(length):
    words, size = [], 0
    while size < length:
        words.append(rng.choice(WORDS))
        size += len(words[-1]) + 1
    return " ".join(words)[:length]


POOL = [text(940) for _ in range(500)]


def body_of(n, version):
    """What row `n` holds after its `version`th change: all of one length."""
    return POOL[(n + version) % len(POOL)]


def row_id(n):
    return str(uuid.UUID(int=n + 1))


def changes(first, count, version=0):
    return json.dumps({"changes": [
        {"op": "upsert", "collection": "docs", "id": row_id(n), "properties": {"body": body_of(n, version)}}
        for n in range(first, first + count)]}).encode()


def post(body):
    return call("POST", "/v1/tenants/t0/changes", body, 150)


def gauge(name):
    status, said = call("GET", "/metrics", timeout=5, base=METRICS)
    if status != 200:
        return None
    values = [float(l.rsplit(" ", 1)[1]) for l in said.decode().splitlines()
              if l.split("{")[0].split(" ")[0] == name]
    return int(sum(values)) if values else None


def create(image, gb, database):
    sh("docker", "rm", "-f", "node", check=False)
    sh("docker", "create", "--name", "node", "--network", "prove", f"--memory={gb}g", f"--memory-swap={gb}g",
       "--cpus=3", "-p", "127.0.0.1:58152:8080", "-p", "127.0.0.1:58153:9464",
       "-v", "data:/data", "-v", "models:/var/lib/vellev/models",
       "-e", f"VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/{database}",
       "-e", "VELLEV_STORE=file:///data/store", "-e", "VELLEV_CACHE_DIR=/data/cache",
       "-e", "VELLEV_API_KEYS=dev-key", "-e", "VELLEV_EMBEDDING_URLS=http://embed:8000",
       "-e", "VELLEV_METRICS_LISTEN=0.0.0.0:9464", image)


def inspect(what):
    return sh("docker", "inspect", "-f", what, "node").strip()


def running():
    return inspect("{{.State.Running}}") == "true"


def killed_for_memory():
    return inspect("{{.State.OOMKilled}}") == "true"


class Sampler:
    """The node's anonymous memory, read from its cgroup on the host, often."""

    def __init__(self):
        self.peak, self.done, self.read = 0, threading.Event(), 0
        self.path = f"/sys/fs/cgroup/system.slice/docker-{inspect('{{.Id}}')}.scope/memory.stat"
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        while not self.done.is_set():
            try:
                with open(self.path) as f:
                    for line in f:
                        if line.startswith("anon "):
                            self.peak = max(self.peak, int(line.split()[1]))
                            self.read += 1
            except OSError:
                pass
            self.done.wait(0.02)

    def stop(self):
        self.done.set()
        self.thread.join()
        assert self.read, f"no memory was sampled from {self.path}"
        return self.peak >> 20


def start():
    sh("docker", "start", "node")
    return Sampler()


def ready(seconds=300):
    began = time.time()
    while time.time() - began < seconds:
        if call("GET", "/health/ready", timeout=5)[0] == 200:
            return True
        if not running():
            return False
        time.sleep(0.1)
    return False


def inside(command):
    return sh("docker", "run", "--rm", "-u", "0", "-v", "data:/data", "-v", "snap:/snap",
              "--entrypoint", "sh", "vellev:base", "-c", command)


def sql(said):
    return sh("docker", "exec", "pg", "psql", "-q", "-t", "-v", "ON_ERROR_STOP=1", "-U", "vellev", "-d", "postgres", "-c", said)


# What the filling node was last seen to hold, for every line that says why not.
SEEN = {"rows": 0, "resident": "not read", "refused": "not read", "kinds": set()}
# Who refused a write, by what each refusal says (NodeError at 6e259494).
REFUSALS = (
    ("its data takes about", "the share"),
    ("its writes not yet flushed", "the share, for writes not yet flushed"),
    ("rows deleted or replaced", "the share, for dead rows"),
    ("no memory for more writes now", "the node: its memory line, or its bound on unflushed rows"),
    ("as many rows unflushed", "the tenant's flush backlog"),
)
# The node's own counts of them since it started. held_at_memory_line is those
# of held_for_memory that were the memory line's; the rest of those, the bound's.
COUNTED = ("held_for_memory", "held_at_memory_line", "over_capacity", "held_for_own_writes", "held_for_dead_rows")


def refused_by(said):
    return next((who for words, who in REFUSALS if words in said), "something else")


def held_now():
    """The rows acknowledged, what the node's last sweep, at most about 10 s old,
    found its tenants to hold, and the writes it has refused."""
    resident = gauge("vellev_tenants_resident_bytes")
    if resident is not None:
        SEEN["resident"] = f"{resident >> 20} MiB"
    counts = [(name, gauge(f"vellev_writes_{name}_total")) for name in COUNTED]
    if all(count is not None for _, count in counts):
        SEEN["refused"] = " ".join(f"{name}={count}" for name, count in counts)
    return (f"{SEEN['rows']} rows acknowledged, vellev_tenants_resident_bytes {SEEN['resident']}, "
            f"writes refused: {SEEN['refused']}")


def not_made(why):
    print(f"STATE NOT MADE (case {CASE}, job {JOB}), NO RESULT: {why} [{held_now()}]", flush=True)
    said = " ".join(why.split())
    print(f"::error title=STATE NOT MADE, NO RESULT ({CASE}, job {JOB})::{said}", flush=True)
    print(sh("docker", "logs", "--tail", "60", "node", check=False), flush=True)
    sys.exit(1)


def taken(body):
    """Send a write until it is taken or refused for good: 200, or 507 and what
    was said."""
    for _ in range(100):
        status, said = post(body)
        said = said.decode(errors="replace")
        who = refused_by(said)
        if status != 200 and who not in SEEN["kinds"]:
            SEEN["kinds"].add(who)
            print(f"FILL first write refused by {who}: {status} {said[:300]}; {held_now()}", flush=True)
        if status in (200, 507):
            return status, said
        if status not in (429, 503) or not running():
            not_made(f"a write was answered {status}, refused by {who}: {said[:300]}")
        time.sleep(3)
    not_made(f"a write was still refused after 100 tries, the last by {who}: {status} {said[:300]}")


def waiting_now():
    """The rows and MiB waiting to be saved, as the node says."""
    rows, held = gauge("vellev_unflushed_rows"), gauge("vellev_unflushed_bytes")
    if rows is None or held is None:
        not_made("the node does not say what is waiting to be saved")
    return rows, held / (1 << 20)


def change_tail():
    """Change rows until as much waits as may, stopping at the first refusal:
    how many rows were changed."""
    # STEP_MIB until a write has shown what one adds.
    changed, step, seen = 0, STEP_MIB, 0
    rows, mib = waiting_now()
    print(f"FILL before the changes: {rows} rows, {mib:.1f} MiB waiting; {held_now()}", flush=True)
    for n in range(TAIL_WRITES):
        if mib + step > CEILING_MIB:
            break
        status, said = post(changes(n * TAIL_ROWS, TAIL_ROWS, version=1))
        if status != 200:
            said = said.decode(errors="replace")
            print(f"FILL change {n} refused by {refused_by(said)}, no more are sent: {status} {said[:300]}",
                  flush=True)
            # A refusal can ask for a flush: what counts is what still waits.
            time.sleep(30)
            rows, mib = waiting_now()
            print(f"FILL 30 s after the refusal: {rows} rows, {mib:.1f} MiB waiting; {held_now()}", flush=True)
            break
        changed += TAIL_ROWS
        before = mib
        rows, mib = waiting_now()
        seen = max(seen, mib - before)  # less than nothing after a flush
        step = seen or step
        print(f"FILL change {n} taken: {rows} rows, {mib:.1f} MiB waiting", flush=True)
    return changed


def flush_finished(segment_files, manifests_before, manifests_after, newest):
    """Why a flush must be taken to have finished, or None. `newest` is the key
    of the newest committed file: it moves with every write, so it only has to
    be a log still."""
    if segment_files:
        return f"finished segment files {segment_files}"
    if manifests_after != manifests_before:
        return f"the manifest files were {manifests_before} and are {manifests_after}"
    if "/log/" not in newest:
        return f"the newest committed file is no log: {newest!r}"
    return None


def checkpoint_now(data):
    """The key of the tenant's newest committed file, as the database names it,
    log or manifest (coordinator/mod.rs:103), and the manifest files in the
    store. A finished flush has put one (partition.rs:3548, 6442)."""
    named = sh("docker", "exec", "pg", "psql", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-U", "vellev", "-d", "base",
               "-c", "select tenant, partition, manifest from vellev.partitions where tenant = 't0' order by 2").strip()
    if not named:
        not_made("the database has no partition of the tenant to read its manifest from")
    files = sorted(sh("sudo", "find", f"{data}/store/t0/0", "-path", "*/manifest/*", "-type", "f").split())
    return named, files


def volumes():
    for volume in ("data", "snap", "models"):
        sh("docker", "volume", "create", volume)
    sh("docker", "run", "--rm", "-u", "0", "-v", "data:/data", "-v", "models:/models",
       "--entrypoint", "chown", "vellev:base", "10001:10001", "/data", "/models")


def begin():
    """A filling node of 2 GiB with one tenant and its collection."""
    sql("create database base")
    create("vellev:base", 2, "base")
    sampler = start()
    if not ready():
        not_made("the filling node did not become ready")
    assert call("PUT", "/v1/tenants/t0")[0] < 300
    schema = {"name": "docs", "properties": [{"name": "body", "data_type": "text", "searchable": True}],
              "embedding": {"provider": "http", "url": "http://embed:8000", "model": "fake", "dimensions": 1536,
                            "properties": ["body"]}}
    assert call("PUT", "/v1/tenants/t0/collections/docs", json.dumps(schema).encode())[0] < 300
    return sampler


def save():
    """Keep what the killed node left, for every start to begin from."""
    inside("cp -a /data/. /snap/")
    sql("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'base'")
    sql("create database snap_db template base")
    # Past the lease the filling node held as it was killed.
    time.sleep(35)


def fill_full():
    """The saved state: the rows acknowledged, those changed last, and what was
    waiting to be saved at the kill."""
    volumes()
    sampler = begin()
    acknowledged, refusal, said_at = 0, None, SAID_EVERY_ROWS
    for size in FILL_ROWS:
        while True:
            status, said = taken(changes(acknowledged, size))
            if status == 507:
                refusal = said
                break
            acknowledged += size
            SEEN["rows"] = acknowledged
            if acknowledged >= said_at:
                print(f"FILL {held_now()}", flush=True)
                said_at += SAID_EVERY_ROWS
            if acknowledged >= MOST_ROWS:
                time.sleep(12)  # past the next sweep, for what is held now
                not_made(f"the share of #348 refused nothing by {MOST_ROWS} rows, about 710 MiB: a finding about "
                         "#348's limit, not about the harness")
    found = re.search(r"about (\d+) bytes of the (\d+)", refusal)
    if not found:
        not_made(f"the refusal does not say what is held: {refusal[:300]}")
    held, capacity = (int(v) >> 20 for v in found.groups())
    print(f"FILL share: {acknowledged} rows acknowledged, held {held} MiB of {capacity} MiB", flush=True)
    if not (480 <= capacity <= 520 and held * 10 >= capacity * 9):
        not_made("the tenant is not at a 25% share of 2 GiB")
    until = time.time() + 300
    while time.time() < until and gauge("vellev_tenants_unsettled") != 0:
        time.sleep(2)
    time.sleep(10)
    print(f"FILL settled: tenants unsettled {gauge('vellev_tenants_unsettled')}; {held_now()}", flush=True)
    changed = change_tail()
    time.sleep(5)
    rows, mib = waiting_now()
    if not running() or killed_for_memory():
        not_made("the filling node was killed")
    print(f"FILL before the kill: {held_now()}", flush=True)
    sh("docker", "kill", "node")
    peak = sampler.stop()
    if not rows or not LEAST_WAITING_MIB <= mib < EARLY_FLUSH_MIB:
        not_made(f"{rows} rows, {mib:.1f} MiB waiting at the kill, where {LEAST_WAITING_MIB} to "
                 f"{EARLY_FLUSH_MIB} MiB were to wait")
    waiting = rows, round(mib, 1)
    print(f"STATE OK (case {CASE}, job {JOB}): {acknowledged} rows acknowledged, {changed} of them changed last, "
          f"waiting at the kill {waiting[0]} rows, {waiting[1]} MiB; filling peak anon {peak} MiB", flush=True)
    save()
    return acknowledged, changed, waiting


def fill_backlog():
    """As fill_full, with flushes hanging and writes taken until the node
    refuses one."""
    volumes()
    data = sh("docker", "volume", "inspect", "-f", "{{.Mountpoint}}", "data").strip()
    segments = f"{data}/store/t0/0/segment"  # blobs.rs:366
    sh("sudo", "mkdir", "-p", segments)
    sh("sudo", "truncate", "-s", "1G", FROZEN)
    sh("sudo", "mkfs.ext4", "-q", "-F", FROZEN)
    sh("sudo", "mount", "-o", "loop", FROZEN, segments)
    sh("sudo", "rmdir", f"{segments}/lost+found")  # mkfs's: the node lists this folder
    sh("sudo", "chown", "-R", "10001:10001", f"{data}/store")
    sampler = begin()
    before = checkpoint_now(data)
    sh("sudo", "fsfreeze", "-f", segments)
    frozen = True
    try:
        acknowledged, mib = 0, 0.0

        def write(count):
            nonlocal acknowledged, mib
            status, said = taken(changes(acknowledged, count))
            if status != 200:
                not_made(f"a write was refused for good with {mib:.1f} MiB waiting: {said[:300]}")
            acknowledged += count
            SEEN["rows"] = acknowledged
            rows, mib = waiting_now()
            print(f"FILL backlog: {acknowledged} rows acknowledged, {rows} rows, {mib:.1f} MiB waiting", flush=True)
            if rows != acknowledged:
                not_made(f"{acknowledged} rows acknowledged and {rows} waiting: the backlog drained")

        while mib < BACKLOG_STEP_UNDER_MIB:
            write(BACKLOG_STEP_ROWS)
        if mib >= BOUND_MIB:
            not_made(f"{mib:.1f} MiB waiting before the last write, past the bound of {BOUND_MIB}")
        write(BACKLOG_LAST_ROWS)
        # One more, sent once: the node is to refuse it, at its bound.
        counted = gauge("vellev_writes_held_for_memory_total"), gauge("vellev_writes_held_at_memory_line_total")
        status, said = post(changes(acknowledged, BACKLOG_STEP_ROWS))
        said = said.decode(errors="replace")
        after = gauge("vellev_writes_held_for_memory_total"), gauge("vellev_writes_held_at_memory_line_total")
        print(f"FILL the write past the bound: {status} by {refused_by(said)}: {said[:300]}; held_for_memory, "
              f"held_at_memory_line {counted} then {after}", flush=True)
        if status != 429 or None in counted + after or after[0] <= counted[0] or after[1] != counted[1]:
            not_made("the node did not refuse the next write at its bound on unflushed rows")
        rows, mib = waiting_now()
        if not running() or killed_for_memory():
            not_made("the filling node was killed")
        # 1: what waits, read while still frozen.
        print(f"FILL still frozen, before the kill: {rows} rows, {mib:.1f} MiB waiting; {held_now()}", flush=True)
        # 2: SIGKILL, and only then thaw. `kill` returns once the signal is pending,
        # so a thread hung on the frozen filesystem ends as it leaves the kernel
        # and runs nothing more. `docker kill` would not say when it was sent.
        pid = inspect("{{.State.Pid}}")
        sh("sudo", "kill", "-KILL", pid)
        sh("sudo", "fsfreeze", "-u", segments)
        frozen = False
        # 3: the old process gone, within a limit.
        until = time.time() + 120
        while running() or os.path.exists(f"/proc/{pid}"):
            if time.time() > until:
                not_made(f"the killed node, process {pid}, had not gone 120 s after the thaw")
            time.sleep(0.2)
        print(f"FILL thawed, and process {pid} has gone", flush=True)
        peak = sampler.stop()
        # 4: no flush finished at the thaw. A file being uploaded has '#' in its name.
        segment_files = [f for f in sh("sudo", "find", segments, "-type", "f").split() if "#" not in f]
        after = checkpoint_now(data)
        print(f"FILL after the kill: segment files {segment_files}; manifest before {before}, after {after}", flush=True)
        finished = flush_finished(segment_files, before[1], after[1], after[0].split("|")[2])
        if finished:
            not_made(f"a flush finished, the backlog is not all unflushed on disk: {finished}")
    finally:
        if frozen:
            sh("sudo", "fsfreeze", "-u", segments, check=False)
    sh("sudo", "umount", segments)
    sh("sudo", "rmdir", segments)  # root's: a node makes its own as it flushes
    if rows != acknowledged or mib < LEAST_BACKLOG_MIB:
        not_made(f"{rows} of {acknowledged} rows, {mib:.1f} MiB waiting at the kill, where {LEAST_BACKLOG_MIB} MiB "
                 "or more was to wait")
    waiting = rows, round(mib, 1)
    print(f"STATE OK (case {CASE}, job {JOB}): {acknowledged} rows acknowledged, waiting at the kill "
          f"{waiting[0]} rows, {waiting[1]} MiB; filling peak anon {peak} MiB", flush=True)
    save()
    return acknowledged, 0, waiting


def restore():
    sh("docker", "rm", "-f", "node", check=False)
    inside("find /data -mindepth 1 -delete && cp -a /snap/. /data/")
    sql("drop database if exists base with (force)")
    sql("create database base template snap_db")
    if CASE == "warm":
        inside(f"mkdir -p /data/cache && printf '%s' '{WARM_LIST}' > /data/cache/warm-tenants.json "
               "&& chown -R 10001:10001 /data/cache")
    subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", shell=True, check=True)


def copies_opened():
    status, said = call("GET", "/metrics", timeout=5, base=METRICS)
    if status != 200:
        return 0
    return sum(float(line.rsplit(" ", 1)[1]) for line in said.decode().splitlines()
               if line.startswith('vellev_tenant_opens_total{') and 'kind="copy"' in line)


def warmed(began):
    """Wait for warming to have opened the copy: "loaded", "died", "not
    exercised" where the node says it did not open it, or "no answer"."""
    while time.time() - began < ANSWERED_WITHIN:
        if copies_opened():
            print(f"  warmed by {time.time() - began:.1f}s", flush=True)
            return "loaded"
        if not running():
            return "died"
        time.sleep(1)
    got = subprocess.run(["docker", "logs", "node"], capture_output=True, text=True)
    said = [line for line in (got.stdout + got.stderr).splitlines()
            if "warm list is unreadable" in line or "warming stopped" in line
            or "a tenant on the warm list was not opened" in line]
    print("\n".join(f"  {line[:400]}" for line in said[-5:]), flush=True)
    return "not exercised" if said else "no answer"


def until_answered(ask, began):
    """Ask until a 200 or the limit: whether a 200 came at all, whether it came
    by the limit, and each try's answer, when it was sent and how long it took."""
    tries = []
    while running() and time.time() - began < ANSWERED_WITHIN:
        sent = time.time()
        status, said = ask()
        ended = time.time()
        tries.append(f"{status}@{sent - began:.1f}s+{ended - sent:.1f}s")
        if status == 200:
            return True, ended - began <= ANSWERED_WITHIN, tries
        print(f"  {status} {said[:200]}", flush=True)
        time.sleep(3)
    return False, False, tries


def read():
    return call("POST", "/v1/tenants/t0/collections/docs/list", b'{"limit":1}', 150)


KEPT = threading.local()


def get_row(n):
    """GET row `n` on a connection kept for this thread: one for each of some
    hundred thousand rows would run the host out of ports."""
    for last in (False, True):
        if not hasattr(KEPT, "conn"):
            KEPT.conn = http.client.HTTPConnection("127.0.0.1", 58152, timeout=60)
        try:
            KEPT.conn.request("GET", f"/v1/tenants/t0/collections/docs/objects/{row_id(n)}",
                              headers={"authorization": "Bearer dev-key"})
            r = KEPT.conn.getresponse()
            return r.status, r.read()
        except Exception as e:
            KEPT.conn.close()
            del KEPT.conn
            if last:
                return 0, repr(e).encode()


def rows_present(acknowledged, changed, written, upto=None):
    """How many rows there are, and how many of the first `upto`, by default
    every acknowledged one, do not hold what was last acknowledged for them."""
    status, said = call("POST", "/v1/tenants/t0/collections/docs/count", b"{}", 300)
    if status != 200:
        print(f"  count: {status} {said[:200]}", flush=True)
        return None, None
    count = json.loads(said)["count"]

    def wrong(n):
        status, said = get_row(n)
        if status not in (200, 404):
            print(f"  get: {status} {said[:200]}", flush=True)
            return None
        held = json.loads(said)["properties"]["body"] if status == 200 else None
        before = body_of(n, 1 if n < changed else 0)
        if n >= ASKED_ROWS or written is False:
            right = (before,)
        elif written:
            right = (body_of(n, 2),)
        else:  # sent and not acknowledged: either may be there
            right = (before, body_of(n, 2))
        return held not in right

    with concurrent.futures.ThreadPoolExecutor(16) as pool:
        found = list(pool.map(wrong, range(upto or acknowledged)))
    return count, None if None in found else sum(found)


def one_start(image, acknowledged, changed):
    restore()
    create("vellev:" + image, 2, "base")
    sampler = start()
    began = time.time()
    came = ready()
    ready_at = round(time.time() - began, 1)
    reads, writes, read_after = [], [], []
    written, unanswered = False, [] if came else ["ready"]
    # The first step, the read or the warm-up: "ok", "killed", "no answer" or
    # "not exercised".
    first = "no answer"
    if came and CASE == "read":
        _, in_time, reads = until_answered(read, began)
        first = "ok" if in_time else "no answer"
        if not in_time:
            unanswered.append("read")
    elif came:
        first = {"loaded": "ok", "died": "killed"}.get(state := warmed(began), state)
        if state == "no answer":
            unanswered.append("warm")
    if not running():
        first = "killed"
    if first == "ok":
        acked, in_time, writes = until_answered(lambda: post(changes(0, ASKED_ROWS, version=2)), time.time())
        if not in_time:
            unanswered.append("write")
        if writes:
            written = True if acked else None
        _, in_time, read_after = until_answered(read, time.time())
        if not in_time:
            unanswered.append("read_after")
    until = time.time() + 15
    while time.time() < until and running():
        time.sleep(1)
    died, oom = not running(), killed_for_memory()
    peak = sampler.stop()
    if died:
        # Counted on a node with room, so that a kill says nothing of the rows.
        sh("docker", "logs", "--tail", "20", "node", check=False)
        create("vellev:" + image, 8, "base")
        sh("docker", "start", "node")
        time.sleep(35)
        if not ready():
            return dict(first=first, died=died, oom=oom, peak=peak, ready=came, ready_at=ready_at, reads=reads,
                        writes=writes, read_after=read_after, count=None, wrong=None, unanswered=unanswered)
    count, wrong = rows_present(acknowledged, changed, written)
    return dict(first=first, died=died, oom=oom, peak=peak, ready=came, ready_at=ready_at, reads=reads,
                writes=writes, read_after=read_after, count=count, wrong=wrong, unanswered=unanswered)


def scored(got, acknowledged):
    """A start's score: "pass", "not tested" (the known gap), "no result", or
    "FAIL: why"."""
    lost = (got["count"] is not None and got["count"] != acknowledged) or bool(got["wrong"])
    if got["died"] and not got["oom"]:
        return "FAIL: died, not for memory"
    if lost:
        return "FAIL: an acknowledged row is missing or wrong"
    if got["first"] == "no answer":
        return "FAIL: no answer while the node stayed up"
    if got["first"] == "killed":
        return "not tested"
    if got["first"] == "not exercised":
        return "no result"
    if got["died"]:
        return "FAIL: killed for memory at the write step"
    if got["unanswered"]:
        return f"FAIL: unanswered: {','.join(got['unanswered'])}"
    if got["count"] is None or got["wrong"] is None:
        return "FAIL: the rows could not be checked"
    return "pass"


def main():
    acknowledged, changed, waiting = fill_backlog()
    results, failed, proven, margins = [], [], False, []
    scores = {image: [] for image in IMAGES}
    for n in range(PAIRS):
        turn = (JOB + n) % len(IMAGES)
        for image in IMAGES[turn:] + IMAGES[:turn]:
            got = one_start(image, acknowledged, changed)
            score = scored(got, acknowledged)
            scores[image].append(score)
            margin = NODE_MIB - got["peak"]
            if image == "merge":
                margins.append(margin)
            line = (f"RESULT case={CASE} job={JOB} start={n + 1} image={image} score=[{score}] first={got['first']} "
                    f"{'KILLED' if got['died'] else 'survived'} "
                    f"oom_killed={got['oom']} peak_anon={got['peak']}MiB margin={margin}MiB "
                    f"kill={JOB} waiting_at_kill={waiting[0]}rows/{waiting[1]}MiB ready={got['ready']}@{got['ready_at']}s "
                    f"read={','.join(got['reads']) or '-'} write={','.join(got['writes']) or '-'} "
                    f"read_after={','.join(got['read_after']) or '-'} rows_acknowledged={acknowledged} "
                    f"rows_present={got['count']} rows_checked={acknowledged} "
                    f"rows_wrong={got['wrong']} unanswered={','.join(got['unanswered']) or '-'}")
            print(line, flush=True)
            results.append(line)
            if image == "merge" and score.startswith("FAIL"):
                failed.append(line)
            # The check of the rows has to be able to fail: told that nothing
            # was changed, it must find the changed rows wrong.
            if not proven and score == "pass":
                wrong = rows_present(acknowledged, 0, False, max(changed, ASKED_ROWS))[1]
                print(f"  the row check, told that nothing was changed, finds {wrong} rows wrong", flush=True)
                proven = bool(wrong)
    print("\n".join(results), flush=True)
    print(f"RESULT case={CASE} job={JOB}: smallest margin with #366 {min(margins)} MiB of {NODE_MIB}", flush=True)
    for image, got in scores.items():
        print(f"TALLY case={CASE} job={JOB} image={image} starts={len(got)} passed={got.count('pass')} "
              f"failed={sum(s.startswith('FAIL') for s in got)} write_not_tested={got.count('not tested')} "
              f"no_result={got.count('no result')} "
              f"killed_at_write={got.count('FAIL: killed for memory at the write step')}", flush=True)
    if failed:
        print(f"FAIL case {CASE} job {JOB}: {len(failed)} starts with #366 failed", flush=True)
        sys.exit(1)
    tested = scores["merge"].count("pass")
    if tested and not proven:
        print(f"FAIL case {CASE} job {JOB}: the row check was never shown able to fail", flush=True)
        sys.exit(1)
    print(f"PASS case {CASE} job {JOB}: 1 kill, no start with #366 failed, {tested} of {PAIRS} write steps tested",
          flush=True)


main()
