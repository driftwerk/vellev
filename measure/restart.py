"""DW-1214 scratch: restart a 2 GiB node on a large unflushed backlog, and send
a write, or a read and then a write.

restart.py measure SIZE_MIB COPY NAME=SHA...   (images tagged vellev:NAME)
restart.py small TAIL_ROWS COPY NAME=SHA...    (time of the first write)
restart.py prove NAME=SHA...                   (does the row check catch a loss?)
restart.py firstread SIZE_MIB COPY NAME=SHA... (a read is the only request)

The state is made once per job, on 4 GiB, by the image named first: published
rows, then SIZE_MIB of writes that stay unflushed as no segment can be stored.
Every restart is from that saved state. COPY seeds the data, so that each job
fills a copy of its own.
"""
import json, random, subprocess, sys, threading, time, urllib.error, urllib.request, uuid

BASE, METRICS = "http://127.0.0.1:58152", "http://127.0.0.1:58153"
ROWS_A_WRITE, PUBLISHED_WRITES, ASKED_ROWS = 15250, 15, 10
# The unflushed backlog asked for, in MiB, as writes of ROWS_A_WRITE rows.
TAIL_WRITES = {256: 2, 384: 3}
# High on the filling node, so that it takes the whole backlog: a tenant whose
# flushes fail may hold a quarter of the bound.
FILL_BOUND_MIB = 2048
# warmwrite: a warm list names the tenant, so the node opens a copy of it as it
# starts, then a write. uploadsfail: a read then writes, while no segment can be
# stored.
ARMS = ("write", "readwrite", "warmwrite", "uploadsfail")
SMALL_REPEATS = 5

MODE = sys.argv[1]
SIZE, COPY = (int(sys.argv[2]), int(sys.argv[3])) if MODE != "prove" else (0, 0)
SHAS = dict(a.split("=", 1) for a in sys.argv[4 if MODE != "prove" else 2:])
FILLER = "vellev:" + next(iter(SHAS))

rng = random.Random(COPY)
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


def gauge(name, label=""):
    status, said = call("GET", "/metrics", timeout=5, base=METRICS)
    if status != 200:
        return 0
    return sum(float(l.rsplit(" ", 1)[1]) for l in said.decode().splitlines()
               if l.split("{")[0].split(" ")[0] == name and label in l)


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


def fill(published_writes, rows_a_write, tail_writes, tail_rows=None):
    """The saved state; the rows acknowledged in it and the MiB left unflushed."""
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
    while taken < published_writes and tries < 100:
        tries += 1
        status, said = call("POST", "/v1/tenants/t0/changes", changes(next_at, rows_a_write))
        if status == 200:
            taken, next_at = taken + 1, next_at + rows_a_write
        else:
            print(f"FILL publishing: {status} {said[:200]}", flush=True)
        time.sleep(8)
    assert taken == published_writes, f"only {taken} writes published"
    time.sleep(30)
    sampler.stop()
    sh("docker", "stop", "-t", "60", "node")
    print(f"FILL published on 4 GiB: {taken * rows_a_write} rows, {files('segment')} segment files", flush=True)

    inside("find /data/store -type d -name segment -exec chmod 555 {} +")
    create(FILLER, 4, "base", f"VELLEV_UNFLUSHED_MB={FILL_BOUND_MIB}")
    sampler = start()
    assert ready(), sh("docker", "logs", "--tail", "40", "node")
    logs_before, refused, waiting, unflushed = files("log"), 0, 0, 0
    while waiting < tail_writes and refused < 10 and running():
        status, said = call("POST", "/v1/tenants/t0/changes", changes(next_at, tail_rows or rows_a_write))
        if status == 200:
            refused, waiting, next_at = 0, waiting + 1, next_at + (tail_rows or rows_a_write)
            # A flush that fails closes the writer, and the gauge then says
            # nothing of the logs still waiting: keep the most it has said.
            unflushed = max(unflushed, int(gauge("vellev_unflushed_bytes")) >> 20)
        else:
            refused += 1
            print(f"FILL refused: {status} {said[:200]}", flush=True)
            time.sleep(3)
    print(f"FILL backlog: {waiting} writes of {tail_rows or rows_a_write} rows left unflushed, {files('log') - logs_before} new logs, "
          f"unflushed {unflushed} MiB, peak anon {sampler.stop()} MiB, killed while filling {not running()}", flush=True)
    assert running() and not killed_for_memory(), "STATE NOT MADE: the filling node was killed"
    assert waiting == tail_writes, f"STATE NOT MADE: {waiting} of {tail_writes} writes left"
    sh("docker", "kill", "node")
    inside("find /data/store -type d -name segment -exec chmod 755 {} +")
    inside("cp -a /data/. /snap/")
    sql("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'base'")
    sql("create database snap_db template base")
    # Past the lease the filling node held as it was killed.
    time.sleep(35)
    return next_at, unflushed


def restore(arm="write"):
    sh("docker", "rm", "-f", "node", check=False)
    inside("find /data -mindepth 1 -delete && cp -a /snap/. /data/ && rm -f /data/cache/warm-tenants.json")
    if arm == "warmwrite":
        # As another node that read it would list it: a node warms no tenant
        # its list says it wrote for.
        inside("""mkdir -p /data/cache && echo '["t0"]' > /data/cache/warm-tenants.json && chown -R 10001:10001 /data/cache""")
    if arm == "uploadsfail":
        inside("find /data/store -type d -name segment -exec chmod 555 {} +")
    sql("drop database base with (force)")
    sql("create database base template snap_db")
    subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", shell=True, check=True)


def read():
    return call("POST", "/v1/tenants/t0/collections/docs/list", b'{"limit":1}', 150)


def write():
    return call("POST", "/v1/tenants/t0/changes", changes(9_000_000, ASKED_ROWS), 150)


def rows():
    status, said = call("POST", "/v1/tenants/t0/collections/docs/count", b"{}", 300)
    if status != 200:
        print(f"  count: {status} {said[:200]}", flush=True)
        return None
    return json.loads(said)["count"]


def judge(expected, found):
    """The row check: every acknowledged row, and no other, is there."""
    return "rows-match" if found == expected else "ROWS-DIFFER" if found is not None else "ROWS-UNKNOWN"


def timed(ask):
    at = time.time()
    status, said = ask()
    return status, round(time.time() - at, 1), said


def one_restart(arm, acknowledged):
    sampler = start()
    began = time.time()
    came = ready()
    first_read, writes, during, warmed = None, [], [], None
    if came and running() and arm == "warmwrite":
        # The copy is being opened by now; the write does not wait for it.
        time.sleep(1)
        warmed = int(gauge("vellev_tenant_opens_total", 'kind="copy"')) if running() else None
    if came and running() and arm in ("readwrite", "uploadsfail"):
        status, took, said = timed(read)
        first_read = (status, took)
        if status != 200:
            print(f"  read {status} {said[:200]}", flush=True)
    written = threading.Event()

    def reads_beside():
        while not written.wait(1) and running():
            status, took, _ = timed(read)
            during.append((status, took))

    beside = threading.Thread(target=reads_beside, daemon=True)
    if came and running():
        beside.start()
        limit = 120 if arm == "uploadsfail" else 240
        while time.time() - began < limit and running():
            status, took, said = timed(write)
            writes.append((status, took))
            if status == 200:
                break
            print(f"  write {status} {said[:200]}", flush=True)
            time.sleep(5)
        written.set()
        beside.join()
    until = time.time() + 15
    while time.time() < until and running():
        time.sleep(1)
    died, oom = not running(), killed_for_memory()
    given_up = None if died else int(gauge("vellev_opens_given_up_for_a_copy_total"))
    peak = sampler.stop()
    assert sampler.read, f"no memory was sampled from {sampler.path}"
    answered = bool(writes) and writes[-1][0] == 200
    expected = acknowledged + (ASKED_ROWS if answered else 0)
    # After the peak is read, so that counting is not in it.
    found = None if died else rows()
    if not died:
        sh("docker", "kill", "node")
    return {"died": died, "oom": oom, "ready": came, "read": first_read, "writes": writes,
            "during": during, "peak": peak, "expected": expected, "found": found, "given_up": given_up,
            "warmed": warmed}


def said_of(got):
    if got is None:
        return "-"
    return f"{got[0]}/{got[1]}s"


def measure():
    acknowledged, reached = fill(PUBLISHED_WRITES, ROWS_A_WRITE, TAIL_WRITES[SIZE])
    assert reached >= SIZE * 9 // 10, f"STATE NOT MADE: {reached} of {SIZE} MiB unflushed"
    print(f"STATE OK: size asked {SIZE} MiB, reached {reached} MiB, copy {COPY}, {acknowledged} rows acknowledged", flush=True)
    results = []
    for name, sha in SHAS.items():
        for arm in ARMS:
            restore(arm)
            create("vellev:" + name, 2, "base")
            got = one_restart(arm, acknowledged)
            during = got["during"]
            statuses = {s: sum(1 for d in during if d[0] == s) for s in sorted({d[0] for d in during})}
            longest = max((d[1] for d in during), default=0)
            answered = bool(got["writes"]) and got["writes"][-1][0] == 200
            # With uploads failing, "try again" is an answer too.
            if arm == "uploadsfail":
                answered = bool(got["writes"]) and got["writes"][-1][0] in (200, 503)
            passed = not got["died"] and answered and judge(got["expected"], got["found"]) == "rows-match"
            line = (f"RESULT size_asked={SIZE} size_reached={reached} copy={COPY} image={name} commit={sha} arm={arm} "
                    f"{'KILLED' if got['died'] else 'survived'} oom_killed={got['oom']} ready={got['ready']} "
                    f"peak_anon={got['peak']}MiB read={said_of(got['read'])} "
                    f"write={said_of(got['writes'][-1] if got['writes'] else None)} "
                    f"write_tries={','.join(said_of(w) for w in got['writes']) or '-'} "
                    f"reads_during_write={statuses} longest={longest}s "
                    f"rows_expected={got['expected']} rows_found={got['found']} {judge(got['expected'], got['found'])} "
                    f"opens_given_up={got['given_up']} copies_at_1s={got['warmed']} passed={passed}")
            print(line, flush=True)
            results.append(line)
    print("\n".join(results), flush=True)


def first_read():
    """A read opens the tenant on a restarted 2 GiB node: does the node live, how
    near its limit does it come, and how long until the read is answered. No
    write is sent, so no writer is opened and the read's copy is all there is."""
    acknowledged, reached = fill(PUBLISHED_WRITES, ROWS_A_WRITE, TAIL_WRITES[SIZE])
    assert reached >= SIZE * 9 // 10, f"STATE NOT MADE: {reached} of {SIZE} MiB unflushed"
    print(f"STATE OK: size asked {SIZE} MiB, reached {reached} MiB, copy {COPY}, {acknowledged} rows acknowledged", flush=True)
    results = []
    for name, sha in SHAS.items():
        restore()
        create("vellev:" + name, 2, "base")
        sampler = start()
        came = ready()
        asked, status, tries = time.time(), None, []
        while came and time.time() - asked < 240 and running():
            status, took, said = timed(read)
            tries.append(f"{status}/{took}s")
            if status == 200:
                break
            print(f"  read {status} {said[:200]}", flush=True)
            time.sleep(5)
        answered = round(time.time() - asked, 1) if status == 200 else None
        until = time.time() + 15
        while time.time() < until and running():
            time.sleep(1)
        died, oom = not running(), killed_for_memory()
        copies = None if died else int(gauge("vellev_tenant_opens_total", 'kind="copy"'))
        opens = None if died else int(gauge("vellev_tenant_opens_total"))
        peak = sampler.stop()
        assert sampler.read, f"no memory was sampled from {sampler.path}"
        # After the peak is read, so that counting is not in it.
        found = None if died or status != 200 else rows()
        if not died:
            sh("docker", "kill", "node")
        line = (f"RESULT size_asked={SIZE} size_reached={reached} copy={COPY} image={name} commit={sha} arm=read "
                f"{'KILLED' if died else 'survived'} oom_killed={oom} ready={came} answered_after={answered}s "
                f"read_tries={','.join(tries) or '-'} peak_anon={peak}MiB spare={2048 - peak}MiB "
                f"copy_opens={copies} all_opens={opens} {judge(acknowledged, found)}")
        print(line, flush=True)
        results.append(line)
    print("\n".join(results), flush=True)


def small():
    """A small backlog: how long the write that opens the writer takes."""
    acknowledged, reached = fill(PUBLISHED_WRITES, ROWS_A_WRITE, 1, tail_rows=SIZE)
    print(f"STATE OK: tail {SIZE} rows, {reached} MiB unflushed, {acknowledged} rows acknowledged", flush=True)
    results = []
    for repeat in range(SMALL_REPEATS):
        for name, sha in SHAS.items():
            for arm in ("write", "readwrite"):
                restore()
                create("vellev:" + name, 2, "base")
                got = one_restart(arm, acknowledged)
                line = (f"SMALL tail_rows={SIZE} unflushed={reached}MiB image={name} commit={sha} arm={arm} repeat={repeat} "
                        f"{'KILLED' if got['died'] else 'survived'} read={said_of(got['read'])} "
                        f"write_tries={','.join(said_of(w) for w in got['writes']) or '-'} peak_anon={got['peak']}MiB "
                        f"{judge(got['expected'], got['found'])}")
                print(line, flush=True)
                results.append(line)
    print("\n".join(results), flush=True)
    for name in SHAS:
        for arm in ("write", "readwrite"):
            took = sorted(float(l.split("write_tries=")[1].split()[0].split(",")[-1].split("/")[1][:-1])
                          for l in results if f"image={name} " in l and f"arm={arm} " in l and "write_tries=200/" in l)
            print(f"TIME tail_rows={SIZE} image={name} arm={arm}: of {len(took)} answered first time, "
                  f"median {took[len(took) // 2] if took else '-'} s, all {took}", flush=True)


def prove():
    """The row check must pass on the intact state and fail with one row gone."""
    acknowledged, _ = fill(1, 950, 2)
    restore()
    create(FILLER, 4, "base")
    sampler = start()
    assert ready(), sh("docker", "logs", "--tail", "40", "node")
    found = rows()
    intact = judge(acknowledged, found)
    print(f"PROVE intact: rows_expected={acknowledged} rows_found={found} {intact}", flush=True)
    body = json.dumps({"changes": [{"op": "delete", "collection": "docs", "id": str(uuid.UUID(int=1))}]}).encode()
    status, said = call("POST", "/v1/tenants/t0/changes", body)
    assert status == 200, f"the loss was not planted: {status} {said[:200]}"
    found = rows()
    lost = judge(acknowledged, found)
    print(f"PROVE one acknowledged row removed: rows_expected={acknowledged} rows_found={found} {lost}", flush=True)
    sampler.stop()
    caught = intact == "rows-match" and lost == "ROWS-DIFFER" and found == acknowledged - 1
    print(f"PROVE {'CAUGHT the planted loss' if caught else 'FAILED to catch the planted loss'}", flush=True)
    sys.exit(0 if caught else 1)


{"prove": prove, "measure": measure, "small": small, "firstread": first_read}[MODE]()
