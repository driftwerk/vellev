"""DW-1214 scratch: does a 2 GiB node live through opening a large unflushed
backlog when what asks for the tenant first is a read, or warming?

readcopy.py SHAPE NAME=IMAGE...   (SHAPE: large | small writes left waiting,
or quick: a small backlog, to time a write on)

After any start the node lives through, the rows are counted: every row a write
was answered 200 for must be there.

The state: much published on 4 GiB, then writes, still on 4 GiB, with no
segment able to be stored and the unflushed bound a 2 GiB node has, until the
node refuses them; then the node is killed. Checked before anything is measured.
Each image and first request is then run on its own copy of that data and
database. `write` is the control: the writer's open, which DW-1052 is about.
The image named first fills the state.
"""
import json, random, subprocess, sys, threading, time, urllib.error, urllib.request, uuid

SHAPE = sys.argv[1]
IMAGES = dict(a.split("=", 1) for a in sys.argv[2:])
FILLER = next(iter(IMAGES.values()))
BASE, METRICS = "http://127.0.0.1:58152", "http://127.0.0.1:58153"
ROWS_A_WRITE, PUBLISHED_WRITES, STARTS = 15250, 15, 3
# What a 2 GiB node bounds unflushed rows at: an eighth of its memory.
BOUND_MIB = 256
TAIL_ROWS = {"large": ROWS_A_WRITE, "small": 950, "quick": 950}[SHAPE]
QUICK = SHAPE == "quick"
if QUICK:
    PUBLISHED_WRITES, STARTS = 1, 5
ASKED_ROWS = 10

rng = random.Random(1)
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


POOL = [json.dumps({"body": text(940)}) for _ in range(500)]


def changes(first, count):
    return ('{"changes":[' + ",".join(
        '{"op":"upsert","collection":"docs","id":"%s","properties":%s}' % (uuid.UUID(int=n + 1), POOL[n % len(POOL)])
        for n in range(first, first + count)) + "]}").encode()


def gauge(name):
    status, said = call("GET", "/metrics", timeout=5, base=METRICS)
    if status != 200:
        return 0
    return sum(float(l.rsplit(" ", 1)[1]) for l in said.decode().splitlines()
               if l.split("{")[0].split(" ")[0] == name)


def create(image, gb, database, *env):
    sh("docker", "rm", "-f", "node", check=False)
    sh("docker", "create", "--name", "node", "--network", "prove", f"--memory={gb}g", f"--memory-swap={gb}g",
       "--cpus=3", "-p", "127.0.0.1:58152:8080", "-p", "127.0.0.1:58153:9464",
       "-v", "data:/data", "-v", "models:/var/lib/vellev/models",
       "-e", f"VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/{database}",
       "-e", "VELLEV_STORE=file:///data/store", "-e", "VELLEV_CACHE_DIR=/data/cache",
       "-e", "VELLEV_API_KEYS=dev-key", "-e", "VELLEV_MEMORY_MB=512",
       "-e", "VELLEV_EMBEDDING_URLS=http://embed:8000", "-e", "VELLEV_METRICS_LISTEN=0.0.0.0:9464",
       *[a for e in env for a in ("-e", e)], image)


def inspect(what):
    return sh("docker", "inspect", "-f", what, "node").strip()


def running():
    return inspect("{{.State.Running}}") == "true"


def killed_for_memory():
    return inspect("{{.State.OOMKilled}}") == "true"


class Sampler:
    """The node's anonymous memory, read from its cgroup on the host, often."""

    def __init__(self):
        self.peak, self.done = 0, threading.Event()
        ident = inspect("{{.Id}}")
        self.path = f"/sys/fs/cgroup/system.slice/docker-{ident}.scope/memory.stat"
        self.read = 0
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
              "--entrypoint", "sh", FILLER, "-c", command)


def sql(said, database="postgres"):
    return sh("docker", "exec", "pg", "psql", "-q", "-t", "-v", "ON_ERROR_STOP=1", "-U", "vellev", "-d", database, "-c", said)


def files(kind):
    return int(inside(f"find /data/store -path '*/{kind}/*' -type f | wc -l").strip())


def fill():
    for volume in ("data", "snap", "models"):
        sh("docker", "volume", "create", volume)
    sh("docker", "run", "--rm", "-u", "0", "-v", "data:/data", "-v", "models:/models",
       "--entrypoint", "chown", FILLER, "10001:10001", "/data", "/models")
    sql("create database base")
    create(FILLER, 4, "base")
    sampler = start()
    assert ready(), sh("docker", "logs", "--tail", "40", "node")
    assert call("PUT", "/v1/tenants/t0")[0] < 300
    schema = {"name": "docs", "properties": [{"name": "body", "data_type": "text", "searchable": True}],
              "embedding": {"provider": "http", "url": "http://embed:8000", "model": "fake", "dimensions": 1536, "properties": ["body"]}}
    assert call("PUT", "/v1/tenants/t0/collections/docs", json.dumps(schema).encode())[0] < 300
    next_at, taken, tries = 0, 0, 0
    while taken < PUBLISHED_WRITES and tries < 100:
        tries += 1
        status, said = call("POST", "/v1/tenants/t0/changes", changes(next_at, ROWS_A_WRITE))
        if status == 200:
            taken, next_at = taken + 1, next_at + ROWS_A_WRITE
        else:
            print(f"FILL publishing: {status} {said[:200]}", flush=True)
        time.sleep(8)
    assert taken == PUBLISHED_WRITES, f"only {taken} writes published"
    time.sleep(30)
    sampler.stop()
    sh("docker", "stop", "-t", "60", "node")
    print(f"FILL published on 4 GiB: {taken * ROWS_A_WRITE} rows, {files('segment')} segment files", flush=True)

    inside("find /data/store -type d -name segment -exec chmod 555 {} +")
    create(FILLER, 4, "base", f"VELLEV_UNFLUSHED_MB={BOUND_MIB}")
    sampler = start()
    assert ready(), sh("docker", "logs", "--tail", "40", "node")
    logs_before, refused, waiting, unflushed = files("log"), 0, 0, 0
    while refused < 10 and running() and not (QUICK and waiting == 4):
        status, said = call("POST", "/v1/tenants/t0/changes", changes(next_at, TAIL_ROWS))
        if status == 200:
            refused, waiting, next_at = 0, waiting + 1, next_at + TAIL_ROWS
            # Read while the writer is held: a flush that fails closes it, and
            # the gauge then says nothing of the logs still waiting.
            unflushed = int(gauge("vellev_unflushed_bytes")) >> 20
        else:
            refused += 1
            print(f"FILL refused: {status} {said[:200]}", flush=True)
            time.sleep(3)
    print(f"FILL backlog ({SHAPE}, filled by {next(iter(IMAGES))} on 4 GiB): {waiting} writes of {TAIL_ROWS} rows left unflushed, {files('log') - logs_before} new logs, "
          f"unflushed {unflushed} MiB, peak anon {sampler.stop()} MiB, killed while filling {not running()}", flush=True)
    assert running() and not killed_for_memory(), "STATE NOT MADE: the filling node was killed"
    enough = waiting == 4 if QUICK else waiting and unflushed >= BOUND_MIB * 9 // 10
    assert enough, f"STATE NOT MADE: {waiting} writes left, {unflushed} of {BOUND_MIB} MiB unflushed"
    print(f"STATE OK: {unflushed} MiB unflushed against a bound of {BOUND_MIB} MiB", flush=True)
    # The list a node keeps as it goes is written by its sweep.
    print("FILL warm list:", inside("cat /data/cache/warm-tenants.json 2>/dev/null || echo none").strip(), flush=True)
    sh("docker", "kill", "node")
    inside("find /data/store -type d -name segment -exec chmod 755 {} +")
    inside("cp -a /data/. /snap/")
    sql("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'base'")
    sql("create database snap_db template base")
    return next_at


def restore(first):
    sh("docker", "rm", "-f", "node", check=False)
    inside("find /data -mindepth 1 -delete && cp -a /snap/. /data/")
    sql("drop database base with (force)")
    sql("create database base template snap_db")
    if first == "warm":
        # As a node that served the tenant's reads and wrote nothing for it lists it.
        inside("""mkdir -p /data/cache && echo '[{"tenant":"t0","wrote":false}]' > /data/cache/warm-tenants.json && chown -R 10001:10001 /data/cache""")
    else:
        inside("rm -f /data/cache/warm-tenants.json")
    subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", shell=True, check=True)


def ask(first):
    if first in ("write", "readwrite"):
        return call("POST", "/v1/tenants/t0/changes", changes(9_000_000, ASKED_ROWS), 150)
    return call("POST", "/v1/tenants/t0/collections/docs/list", b'{"limit":1}', 150)


def rows():
    status, said = call("POST", "/v1/tenants/t0/collections/docs/count", b"{}", 300)
    if status != 200:
        print(f"  count: {status} {said[:200]}", flush=True)
        return None
    return json.loads(said)["count"]


def one_start(first, next_row, written):
    checkpoints = files("manifest")
    sampler = start()
    began = time.time()
    came = ready()
    answered, said_status, resident = None, None, 0
    if first == "warm":
        while time.time() - began < 90 and running():
            resident = max(resident, int(gauge("vellev_tenants_resident_bytes")) >> 20)
            time.sleep(1)
    if came and running() and first == "readwrite":
        # A copy opened by a read is still held while the writer opens.
        status, said = ask("read")
        print(f"  the read before the write: {status} after {time.time() - began:.1f}s", flush=True)
    if came and running():
        while time.time() - began < 240 and running():
            asked_at = time.time()
            status, said = ask(first)
            said_status = status
            if status == 200:
                answered = time.time() - began
                took = time.time() - asked_at
                if first in ("write", "readwrite"):
                    written.append(True)
                    print(f"  the write took {took:.2f}s", flush=True)
                    if QUICK:
                        again = time.time()
                        status, said = ask(first)
                        print(f"  a second write: {status} in {time.time() - again:.2f}s", flush=True)
                break
            print(f"  answer {status} {said[:200]}", flush=True)
            time.sleep(2)
    until = time.time() + 15
    while time.time() < until and running():
        resident = max(resident, int(gauge("vellev_tenants_resident_bytes")) >> 20)
        time.sleep(1)
    died, oom = not running(), killed_for_memory()
    peak = sampler.stop()
    assert sampler.read, f"no memory was sampled from {sampler.path}"
    missing = None
    if not died and answered is not None:
        # After the peak is read, so that counting is not in it.
        found = rows()
        if found is not None:
            missing = max(0, next_row + (ASKED_ROWS if written else 0) - found)
            print(f"  rows: {found}, acknowledged {next_row + (ASKED_ROWS if written else 0)}", flush=True)
    logs = subprocess.run(["docker", "logs", "--since", str(int(began)), "node"], capture_output=True, text=True)
    for line in (logs.stdout + logs.stderr).splitlines():
        if "the read before" in line or "warm" in line or "committed what was replayed" in line or "built a segment while replaying" in line:
            print("  log:", line[:240], flush=True)
    if not died:
        sh("docker", "kill", "node")
    return {"died": died, "oom": oom, "ready": came, "answered": answered, "status": said_status,
            "peak": peak, "resident": resident, "missing": missing,
            "checkpoints": files("manifest") - checkpoints}


def uploads(seconds=180):
    """Writes and reads, side by side, while no segment can be stored."""
    seen = {"write": [], "read": []}
    until = time.time() + seconds

    def keep(kind, every):
        while time.time() < until and running():
            at = time.time()
            status, _ = ask(kind)
            seen[kind].append((status, time.time() - at))
            time.sleep(every)

    threads = [threading.Thread(target=keep, args=a) for a in (("write", 2), ("read", 1))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    for kind, got in seen.items():
        for status in sorted({s for s, _ in got}):
            times = sorted(t for s, t in got if s == status)
            print(f"RESULT {SHAPE} uploads-failing {kind}s answered {status}: {len(times)}, "
                  f"median {times[len(times) // 2]:.1f}s, longest {times[-1]:.1f}s", flush=True)


next_row = fill()
results = []
for name, image in IMAGES.items():
    for first in ("write", "readwrite") if QUICK else ("read", "warm", "write", "readwrite"):
        restore(first)
        create(image, 2, "base")
        written = []
        for n in range(1, STARTS + 1):
            if QUICK and n > 1:
                # Each timed start is a restart on the same backlog.
                restore(first)
                create(image, 2, "base")
                written = []
            got = one_start(first, next_row, written)
            answered = "never" if got["answered"] is None else f"after {got['answered']:.1f}s"
            line = (f"RESULT {SHAPE} {name} first={first} start {n}: died={got['died']} oom_killed={got['oom']} "
                    f"ready={got['ready']} answered {answered} (last status {got['status']}) peak_anon={got['peak']}MiB "
                    f"tenants_resident_seen={got['resident']}MiB new_checkpoints={got['checkpoints']} "
                    f"acknowledged_rows_missing={got['missing']}")
            print(line, flush=True)
            results.append(line)
            if not got["died"]:
                if QUICK:
                    continue
                break
            time.sleep(35)
    if not QUICK:
        restore("read")
        inside("find /data/store -type d -name segment -exec chmod 555 {} +")
        create(image, 2, "base")
        sampler = start()
        assert ready(), sh("docker", "logs", "--tail", "40", "node")
        print(f"UPLOADS {name}:", flush=True)
        uploads()
        print(f"RESULT {SHAPE} {name} uploads-failing: died={not running()} oom_killed={killed_for_memory()} "
              f"peak_anon={sampler.stop()}MiB", flush=True)
        sh("docker", "kill", "node", check=False)
print("\n".join(results), flush=True)
