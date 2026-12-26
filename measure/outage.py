"""Every flush refused by the store while many tenants keep writing (DW-1052).

outage.py BASE METRICS EMBED CONTAINER KIND IMAGE
KIND: made (the largest write, its vectors still to be made) | supplied (the largest
body, its vectors with it).
"""
import datetime
import base64, json, re, random, struct, subprocess, sys, threading, time, urllib.request, urllib.error, uuid

BASE, METRICS, EMBED, CONTAINER, KIND, IMAGE, STORE = sys.argv[1:8]
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from judge import judge
TENANTS, OUTAGE = int(os.environ.get("SENDERS", "20")), int(os.environ.get("OUTAGE", "300"))
BODY_MIB = int(os.environ.get("BODY_MIB", "32"))
# SEED: what a data set is built from, so that sets built apart differ.
SEED = int(os.environ.get("SEED") or "1")
STARTED = time.time()
rng = random.Random(SEED)
print(f"SET case={os.environ.get('CASE', '')} seed={SEED}", flush=True)
WORDS = [f"w{i}" for i in range(20000)]

def call(method, path, body=None, timeout=600, named=None):
    headers = {"authorization": "Bearer dev-key", "content-type": "application/json",
               "x-vellev-request": named or str(uuid.uuid4())}
    req = urllib.request.Request(BASE + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except OSError as e:
        return 0, str(e).encode()

def text(length):
    words = []
    while sum(len(w) + 1 for w in words) < length:
        words.append(rng.choice(WORDS))
    return " ".join(words)[:length]

def ident(n):
    return str(uuid.UUID(int=n + 1))

DISTINCT = os.environ.get("DISTINCT") == "1"

def properties(n, pool):
    """The pool's row, or with DISTINCT its words in an order of row n's own: no two
    texts alike, so each has a vector made for it; the same words and length."""
    row = pool[n % len(pool)]
    if not DISTINCT:
        return row
    head, _, tail = row.partition('{"body": "')
    body, _, rest = tail.partition('"')
    words = body.split(" ")
    random.Random(n).shuffle(words)
    return head + '{"body": "' + " ".join(words) + '"' + rest

def changes(first, count, pool):
    return ('{"changes":[' + ",".join(
        '{"op":"upsert","collection":"docs","id":"%s","properties":%s}' % (ident(n), properties(n, pool))
        for n in range(first, first + count)) + ']}').encode()

def gauges():
    out = {}
    try:
        with urllib.request.urlopen(METRICS + "/metrics", timeout=5) as r:
            for line in r.read().decode().splitlines():
                if line.startswith(("vellev_allocator", "vellev_process_resident", "vellev_memory", "vellev_merge", "vellev_tenants", "vellev_unflushed_bytes", "vellev_writes_held", "vellev_flush", "vellev_segments")) and "_bucket" not in line:
                    name, value = line.rsplit(" ", 1)
                    if not name.startswith("vellev_process_resident"):
                        name = name.split("{")[0]
                    out[name] = out.get(name, 0) + float(value)
    except OSError:
        pass
    return {k: int(v) for k, v in out.items()}

def inside(command):
    """As root on the node's data volume."""
    got = subprocess.run(["docker", "run", "--rm", "-u", "0", "-v", "data:/data", "--entrypoint", "sh", IMAGE, "-c", command],
                         capture_output=True, text=True)
    assert got.returncode == 0, got.stderr
    return got.stdout

def cgroup(name):
    return subprocess.run(["docker", "exec", CONTAINER, "cat", "/sys/fs/cgroup/" + name], capture_output=True, text=True).stdout

peak_anon = 0
done = threading.Event()
def state():
    return subprocess.run(["docker", "inspect", "-f", "oomkilled={{.State.OOMKilled}} running={{.State.Running}} restarts={{.RestartCount}}", CONTAINER], capture_output=True, text=True).stdout.strip()

timeline = []
flying = {}
statuses = {}
died = threading.Event()
lives = []

def finished_at():
    said = subprocess.run(["docker", "inspect", "-f", "{{.State.FinishedAt}}", CONTAINER], capture_output=True, text=True).stdout.strip()
    return datetime.datetime.fromisoformat(said[:26].rstrip("Z") + "+00:00").timestamp()

def sample(stop=None):
    global peak_anon
    began = time.time()
    life = {"rows": [], "ran": 0.0, "died": False, "began": began}
    lives.append(life)
    while not done.is_set() and not (stop and stop.is_set()):
        # docker answers with an error's text as the node dies: said, with its
        # time, and the sampling goes on to see the death.
        try:
            anon = 0
            for line in cgroup("memory.stat").splitlines():
                parts = line.split()
                if len(parts) == 2 and parts[0] == "anon":
                    anon = int(parts[1])
            peak_anon = max(peak_anon, anon)
            if anon:
                held = gauges()
                stat = dict(l.split() for l in cgroup("memory.stat").splitlines() if len(l.split()) == 2)
                row = (round(time.time() - began, 2), anon >> 20, held, {"file_mib": int(stat.get("file", 0)) >> 20, "kernel_mib": int(stat.get("kernel", 0)) >> 20, "current_mib": int(cgroup("memory.current") or 0) >> 20, "in_flight": sorted(flying.values()), "answered": dict(statuses)})
                timeline.append(row)
                life["rows"].append(row)
                # The cgroup goes with the node: the last read before it did.
                top, events = cgroup("memory.peak").strip(), cgroup("memory.events")
                if top.isdigit():
                    life["memory_peak"] = max(life.get("memory_peak", 0), int(top) >> 20)
                events = {k: int(v) for k, v in (l.split() for l in events.splitlines() if len(l.split()) == 2) if v.isdigit()}
                if "oom" in events:
                    life["events"] = events
                print("ROW", json.dumps(row), flush=True)
        except ValueError as e:
            print(f"SAMPLE ERROR at {time.time():.2f}: {e!r:.300}", flush=True)
        life["ran"] = time.time() - began
        if "running=false" in state():
            life["died"], life["ran"] = True, finished_at() - began
            died.set()
            print(f"NODE DIED {state()} after {time.time() - began:.1f}s of load; the last samples (s, anon MiB, gauges):", flush=True)
            for row in timeline[-12:]:
                print("sample", row, flush=True)
            return
        done.wait(0.2)

names = [f"t{t}" for t in range(TENANTS)]
embedding = ({"provider": "http", "url": "http://embed:8000", "model": "fake", "dimensions": 1536, "properties": ["body"]} if KIND == "made"
             else {"provider": "none", "model": "client", "dimensions": 1536 if KIND == "supplied-wide" else 768})
vector = base64.b64encode(struct.pack("<768f", *(rng.uniform(-1, 1) for _ in range(768)))).decode()
if KIND == "made":
    pool, count = [json.dumps({"body": text(940)}) for _ in range(500)], 30500
elif KIND == "supplied-wide":
    vector = base64.b64encode(struct.pack("<1536f", *(rng.uniform(-1, 1) for _ in range(1536)))).decode()
    pool, count = [json.dumps({"body": text(940)}) + ',"vector":"' + vector + '"' for _ in range(500)], 3400
else:
    pool, count = [json.dumps({"body": text(700)}) + ',"vector":"' + vector + '"' for _ in range(500)], 7000
# Bodies of about BODY_MIB, the largest being just under the 32 MiB the node takes.
count = max(100, count * BODY_MIB // 32)
print(f"SWEEP senders={TENANTS} body_mib={len(changes(0, count, pool)) / 2**20:.1f} rows={count} kind={KIND} store={STORE}", flush=True)
small = [json.dumps({"body": text(100)}) + ("" if KIND == "made" else ',"vector":"' + vector + '"') for _ in range(10)]

acked = {name: [] for name in names}
for name in names:
    status, said = call("PUT", f"/v1/tenants/{name}")
    assert status < 300, (status, said)
    schema = {"name": "docs", "properties": [{"name": "body", "data_type": "text", "searchable": True}], "embedding": embedding}
    status, said = call("PUT", f"/v1/tenants/{name}/collections/docs", json.dumps(schema).encode())
    assert status < 300, (status, said)
    status, said = call("POST", f"/v1/tenants/{name}/changes", changes(0, 10, small))
    assert status == 200, (status, said)
    acked[name].append((0, 10))

def asked():
    with urllib.request.urlopen(EMBED + "/state", timeout=10) as r:
        return json.loads(r.read())["seen"]

asked_before = asked()
# A plain file where each partition's segments would go: every flush fails, the log is still written.
dirs = [d for d in inside("find /data/store -type d -name log").split() if d.split("/")[3] in names]
assert len(dirs) == TENANTS, dirs
blocks = [d.rsplit("/", 1)[0] + "/segment" for d in dirs]
if STORE == "refusing":
    inside("; ".join(f"test ! -e {b} && touch {b}" for b in blocks))

# PRECHECK: before anything long, the write this case leaves waiting is one the image takes,
# 20 rows more is one it refuses for good, and the gauge reads what the case expects.
if os.environ.get("PRECHECK"):
    inside("; ".join(f"test ! -e {b} && touch {b}" for b in blocks))
    rows, expect = int(os.environ["TAIL_ROWS"]), int(os.environ["EXPECT_MIB"])
    over, said = call("POST", f"/v1/tenants/{names[0]}/changes", changes(1000, rows + 20, pool))
    print(f"PRECHECK {rows + 20} rows: {over} {said[:200]!r}", flush=True)
    status, said = call("POST", f"/v1/tenants/{names[0]}/changes", changes(1000, rows, pool))
    time.sleep(0.5)
    got = int(gauges().get("vellev_unflushed_bytes", 0)) >> 20
    print(f"PRECHECK {rows} rows: {status} {said[:200] if status != 200 else b''!r}; unflushed {got}MiB, expected {expect}", flush=True)
    good = over == 413 and status == 200 and abs(got - expect) <= max(4, expect // 25)
    print(f"PRECHECK {'PASS' if good else 'FAIL'}", flush=True)
    sys.exit(0 if good else 2)

crashed = []
first_stop = threading.Event()
def sampled():
    try:
        sample(first_stop)
    except BaseException as e:
        crashed.append(repr(e))
        raise

sampler = threading.Thread(target=sampled, daemon=True)
sampler.start()
# The largest write the node accepts.
while True:
    status, said = call("POST", f"/v1/tenants/{names[0]}/changes", changes(1000, count, pool))
    print(f"first of {count} rows: {status} {said[:200] if status != 200 else b''!r}", flush=True)
    if status != 413:
        break
    count -= 500
if status == 200:
    acked[names[0]].append((1000, count))
if KIND == "made" and asked() == asked_before:
    print("OUTAGE VOID: vectors were to be made and the embedding server was never asked", flush=True)
    sys.exit(2)

FILL = int(os.environ.get("FILL", "0"))
NODE_MEMORY = int(os.environ.get("NODE_GB", "2"))

def remake(node_gb, flush_rows="", malloc=""):
    """The same data under a node made afresh, not started."""
    subprocess.run(["docker", "rm", "-f", CONTAINER], check=True, capture_output=True)
    os.environ.update(NODE_GB=str(node_gb), FLUSH_ROWS=flush_rows, MALLOC=malloc)
    subprocess.run(["bash", "-c", "node create"], check=True, capture_output=True)

def up():
    subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
    for _ in range(600):
        if call("GET", "/health/ready", timeout=5)[0] == 200 or "running=false" in state():
            break
        time.sleep(0.5)

BACKLOG = {}

def said_backlog():
    b = BACKLOG
    return (f"{b.get('rows')} rows waiting in all tenants, {b.get('mib')} MiB (measured bytes a row times rows; "
            f"the gauge said {b.get('gauge')} MiB), built on {b.get('built')} GiB")

def flushed():
    """Wait until the tenant answers with nothing unflushed, and say what it holds, in MiB.
    Asked while it is read: over the memory budget, one unused for a second may be let go,
    and the gauges then read 0."""
    began, seen = time.time(), {}
    while time.time() - began < 600:
        status, _said = call("POST", f"/v1/tenants/{names[0]}/collections/docs/list", json.dumps({"limit": 1}).encode())
        time.sleep(0.3)
        seen = gauges()
        held = int(seen.get("vellev_tenants_resident_bytes", 0)) >> 20
        if status == 200 and held and seen.get("vellev_unflushed_bytes") == 0:
            return held
        time.sleep(2)
    print(f"OUTAGE VOID: still {int(seen.get('vellev_unflushed_bytes', 0)) >> 20} MiB unflushed after publishing", flush=True)
    sys.exit(2)

PUBLISHED = {}

def steady(label, quiet=30, within=900):
    """Wait until the tenant's held figure reads the same for `quiet` seconds, with no flush or
    merge due or under way, and say it, in bytes. Read often: unused for a second, the tenant may
    be let go. Every reading is printed."""
    began, held, since = time.time(), None, None
    while time.time() - began < within:
        status = call("POST", f"/v1/tenants/{names[0]}/collections/docs/list", json.dumps({"limit": 1}).encode(), 60)[0]
        time.sleep(0.5)
        seen = gauges()
        now = seen.get("vellev_tenants_resident_bytes", 0)
        busy = seen.get("vellev_tenants_unsettled")
        print(f"READING {label}: {time.time() - began:.1f}s list {status} held {now} unsettled {busy} "
              f"unflushed {seen.get('vellev_unflushed_bytes')}", flush=True)
        if status != 200 or not now or busy != 0:
            held, since = None, None
        elif now != held:
            held, since = now, time.time()
        elif time.time() - since >= quiet:
            print(f"STEADY {label}: {held} bytes ({held >> 20} MiB)", flush=True)
            return held
    print(f"OUTAGE VOID: {label}: the held figure never settled", flush=True)
    sys.exit(2)

def fill():
    """FILL writes published on 4 GiB, where the node cannot be killed for them;
    then, at its own memory and with no segment able to be stored, writes until
    it refuses them; then the node is killed."""
    next_at, refused, taken = 100_000, 0, 0
    def write(count=count):
        nonlocal next_at, taken
        name = names[taken % TENANTS]
        status, said = call("POST", f"/v1/tenants/{name}/changes", changes(next_at, count, pool))
        if status == 200:
            acked[name].append((next_at, count))
            next_at += count
            taken += 1
        return status, said
    first_stop.set()
    sampler.join()
    # PUBLISH_FLUSH_ROWS: every published write is flushed, and waited for: one still
    # unflushed as uploads are refused is replayed beside the write this case is about.
    # ONE_FLUSH: no write is waited for, so that FLUSH_ROWS, the rows of them all,
    # flushes them as one segment.
    one_flush = os.environ.get("ONE_FLUSH")
    if one_flush:
        os.environ["UNFLUSHED_MB"] = "0"
    remake(int(os.environ.get("PUBLISH_GB") or 4), os.environ.get("PUBLISH_FLUSH_ROWS", ""))
    up()
    os.environ["UNFLUSHED_MB"] = ""
    tries = 0
    while taken < FILL - 1 and tries < 200:
        tries += 1
        status, said = write()
        if status != 200:
            print(f"FILL publishing: {status} {said[:200]}", flush=True)
            time.sleep(2)
        if not one_flush:
            flushed()
    assert taken == FILL - 1, f"only {taken} writes published"
    # PUBLISHED_MIB: publish on until the tenant holds this much, the last writes smaller.
    target = int(os.environ.get("PUBLISHED_MIB") or "0")
    held = flushed()
    while target and held < target - 3 and tries < 400:
        tries += 1
        rows = sum(c for spans in acked.values() for _, c in spans)
        status, said = write(min(count, max(100, (target - held) * rows // held)))
        if status != 200:
            print(f"FILL publishing: {status} {said[:200]}", flush=True)
        held = flushed()
    assert not target or held >= target - 3, f"holds {held} MiB, not {target}"
    PUBLISHED["bytes"] = steady("published")
    # DEAD_TARGET "held:live", in MiB: publish on to `held`, then delete the oldest rows
    # of every write, merges off so that they stay, until `live` is left.
    if os.environ.get("DEAD_TARGET"):
        held_mib, live_mib = map(int, os.environ["DEAD_TARGET"].split(":"))
        total = lambda: sum(c for spans in acked.values() for _, c in spans)
        for _ in range(5):
            h = PUBLISHED["bytes"]
            extra = ((held_mib << 20) - h) * total() // h
            if extra < 500:
                break
            status, said = write(min(count, extra))
            assert status == 200, (status, said[:300])
            flushed()
            PUBLISHED["bytes"] = steady("published")
        merge_bytes = os.environ.get("MERGE_BYTES", "")
        os.environ["MERGE_BYTES"] = "1"
        time.sleep(35)
        remake(4, os.environ.get("PUBLISH_FLUSH_ROWS", ""))
        up()
        flushed()
        h, rows = steady("before deleting"), total()
        dead = rows * (h - (live_mib << 20)) // h
        for name in names:
            left = []
            for first, c in acked[name]:
                k = c * dead // rows
                for at in range(first, first + k, 10000):
                    ids = range(at, min(at + 10000, first + k))
                    body = json.dumps({"changes": [{"op": "delete", "collection": "docs", "id": ident(n)} for n in ids]})
                    status, said = call("POST", f"/v1/tenants/{name}/changes", body.encode(), 300)
                    assert status == 200, (status, said[:300])
                left.append((first + k, c - k))
            acked[name][:] = left
        flushed()
        PUBLISHED["bytes"] = steady("published")
        # What is live is what the node says as it refuses a write at a share of 1%.
        os.environ["TENANT_PCT"] = "1"
        time.sleep(35)
        remake(4, os.environ.get("PUBLISH_FLUSH_ROWS", ""))
        up()
        # A write first, so that this node opens the tenant as its writer.
        for _ in range(60):
            status, said = call("POST", f"/v1/tenants/{names[0]}/changes", changes(9_000_000, 10, pool), 120)
            if status not in (429, 503):
                break
            time.sleep(3)
        print(f"BEFORE RESTART: held {steady('before restart')} bytes; {total()} rows live; "
              f"a probe answered {status} {said[:300]!r}", flush=True)
        if status != 507:
            print("OUTAGE VOID: the probe was not refused with the live figure", flush=True)
            sys.exit(2)
        os.environ["TENANT_PCT"] = ""
        os.environ["MERGE_BYTES"] = merge_bytes
        # LAST_READS: one more server, which only reads the tenant, so that it lists it as a copy.
        if os.environ.get("LAST_READS"):
            time.sleep(35)
            remake(4, os.environ.get("PUBLISH_FLUSH_ROWS", ""))
            up()
            flushed()
            print(f"LAST SERVER only read: held {steady('last server, read only')} bytes", flush=True)
    held = PUBLISHED["bytes"] >> 20
    print(f"FILL held after publishing: {held} MiB ({PUBLISHED['bytes']} bytes), none of it unflushed", flush=True)
    print(f"FILL published on 4 GiB: {taken + 1} writes of {count} rows; {state()}", flush=True)
    if os.environ.get("THREE_STATES"):
        subprocess.run(["docker", "kill", CONTAINER], capture_output=True)
        died.set()
        return
    inside("; ".join(f"chmod 555 {b}" for b in blocks))
    remake(int(os.environ.get("BACKLOG_GB") or NODE_MEMORY))
    up()
    before = taken
    rows_before = sum(c for spans in acked.values() for _, c in spans)
    # What one row waiting takes, by the gauge after the first write alone.
    per_row = None
    # TAIL_BODY_MIB: the writes left waiting are smaller, and so there are many.
    tail = os.environ.get("TAIL_BODY_MIB")
    left = max(100, count * int(tail) // BODY_MIB) if tail else count
    left = int(os.environ.get("TAIL_ROWS") or left)
    unreachable = 0
    while refused < 10 and "running=false" not in state() and taken - before < int(os.environ.get("TAIL_WRITES") or "1000000"):
        status, said = write(left)
        if status == 200 and per_row is None:
            got = gauges().get("vellev_unflushed_bytes", 0)
            per_row = got / left if got else None
        if status == 200:
            refused = 0
        else:
            # A node not yet reachable has refused nothing.
            refused += status != 503
            unreachable += status == 503
            assert unreachable < 60, "the node was never reached"
            print(f"FILL refused: {status} {said[:200]}", flush=True)
            time.sleep(3)
    held = gauges()
    # The gauge counts only the tenants open for writes just then, so the label
    # is the rows waiting in all of them, at the measured bytes a row.
    waiting = sum(c for spans in acked.values() for _, c in spans) - rows_before
    BACKLOG.update(rows=waiting, mib=None if per_row is None else int(waiting * per_row) >> 20,
                   gauge=held.get("vellev_unflushed_bytes", 0) >> 20,
                   built=os.environ.get("BACKLOG_GB") or str(NODE_MEMORY))
    print(f"FILL label: {said_backlog()}", flush=True)
    print(f"FILL backlog: {taken - before} writes taken with no flush possible, unflushed {held.get('vellev_unflushed_bytes', 0) >> 20}MiB; {state()}", flush=True)
    # EXPECT_MIB: the backlog this case is about; another one says nothing.
    expect, got = int(os.environ.get("EXPECT_MIB") or "0"), held.get("vellev_unflushed_bytes", 0) >> 20
    if expect and abs(got - expect) > max(4, expect // 25):
        print(f"OUTAGE VOID: {got} MiB waiting, not the {expect} this case is about", flush=True)
        sys.exit(2)
    subprocess.run(["docker", "kill", CONTAINER], capture_output=True)
    died.set()
    # KEEP_BLOCKED: uploads are still refused as the node is started again.
    if not os.environ.get("KEEP_BLOCKED"):
        inside("; ".join(f"chmod 755 {b}" for b in blocks))
    # RESTART_IMAGE: what is started on what was left, at NODE_GB.
    if os.environ.get("RESTART_IMAGE"):
        os.environ["image"] = os.environ["RESTART_IMAGE"]
        remake(NODE_MEMORY)

if FILL:
    fill()
    OUTAGE = 0

slowest, reads, slowest_read = 0.0, {}, 0.0
lock = threading.Lock()
until = time.time() + OUTAGE
start = threading.Barrier(TENANTS)
def writer(t):
    global slowest
    name, first = names[t], 100_000
    body, named = changes(first, count, pool), str(uuid.uuid4())
    start.wait()
    while time.time() < until and not died.is_set():
        began = time.time()
        flying[t] = round(began, 2)
        status, _ = call("POST", f"/v1/tenants/{name}/changes", body, named=named)
        flying.pop(t, None)
        with lock:
            statuses[status] = statuses.get(status, 0) + 1
            slowest = max(slowest, time.time() - began)
        if status == 200:
            acked[name].append((first, count))
            first += count
            body, named = changes(first, count, pool), str(uuid.uuid4())
        else:
            time.sleep(1)

def reader():
    global slowest_read
    i = 0
    while time.time() < until and not died.is_set():
        began = time.time()
        ask = json.dumps({"limit": 5}).encode()
        status, _ = call("POST", f"/v1/tenants/{names[i % TENANTS]}/collections/docs/list", ask, 60)
        reads[status] = reads.get(status, 0) + 1
        slowest_read = max(slowest_read, time.time() - began)
        i += 1
        time.sleep(0.5)

threads = [threading.Thread(target=writer, args=(t,), daemon=True) for t in range(TENANTS)] + [threading.Thread(target=reader, daemon=True)]
for th in threads: th.start()
while time.time() < until and not died.is_set():
    died.wait(30)
    print(f"outage: anon peak {peak_anon >> 20}MiB writes {statuses} {gauges()}", flush=True)
for th in threads: th.join()
during = peak_anon
if STORE == "refusing":
    print(f"segment blocks still plain files: {inside('; '.join(f'test -f {b} && echo y' for b in blocks)).split().count('y')}/{TENANTS}")

if STORE == "refusing":
    inside("; ".join(f"rm {b}" for b in blocks))
killed = state()
# How many times to start a killed node again, one after another, with no sender.
RESTARTS, WATCH = int(os.environ.get("RESTARTS", "0")), 120
# More memory for one start, to get a looping node out; empty for none.
UNSTICK, NODE_GB = os.environ.get("UNSTICK", ""), os.environ.get("NODE_GB", "2")
next_first = 5_000_000

def logged():
    got = subprocess.run(["docker", "logs", CONTAINER], capture_output=True, text=True).stdout
    return [line for line in got.splitlines() if line.startswith("LOTS")]

OPEN_SAYS = ("built a segment while replaying", "replayed; committing what was built", "committed what was replayed")

def opening_said():
    """What the node's log says of an open in lots, with when it said it."""
    got = subprocess.run(["docker", "logs", "-t", CONTAINER], capture_output=True, text=True)
    out = []
    for line in (got.stdout + got.stderr).splitlines():
        for said in OPEN_SAYS:
            if said in line:
                stamp = line.split(" ", 1)[0].rstrip("Z")[:26]
                when = datetime.datetime.fromisoformat(stamp).replace(tzinfo=datetime.timezone.utc).timestamp()
                out.append((when, said))
    return sorted(out)

def lots():
    said = [what for _, what in opening_said()]
    return (said.count(OPEN_SAYS[0]), said.count(OPEN_SAYS[2]))

def trace(label, life, opened, seen):
    """When the memory peaked, beside what the open said and when the write was taken."""
    began = life["began"]
    for when, said in opening_said()[seen:]:
        print(f"TRACE {label} at {when - began:6.1f}s: {said}", flush=True)
    if opened is not None:
        print(f"TRACE {label} at {opened:6.1f}s: the first write was answered", flush=True)
    if not life["rows"]:
        return
    top = max(life["rows"], key=lambda r: r[1])
    until = max(opened or 0, top[0]) + 10
    for row in life["rows"]:
        if row[0] > until:
            break
        held = lambda gauge: int(row[2].get(gauge, 0)) >> 20
        print(f"TRACE {label} at {row[0]:6.1f}s: anon {row[1]} unflushed {held('vellev_unflushed_bytes')} "
              f"flush build {held('vellev_flush_build_bytes')} tenant {held('vellev_tenants_resident_bytes')} MiB"
              f"{'  <- PEAK' if row is top else ''}", flush=True)

last = {}

def stored(live=False):
    """The store's files by kind: how many, and their bytes; and how many
    vanished as they were counted, which only a node still up (live) may cause.
    Anything else that goes wrong ends the run."""
    listing = "LC_ALL=C find /data/store -type f -exec stat -c '%s %n' {} +"
    if live:
        got = subprocess.run(["docker", "run", "--rm", "-u", "0", "-v", "data:/data", "--entrypoint", "sh", IMAGE, "-c", listing],
                             capture_output=True, text=True)
        errors = got.stderr.splitlines()
        # A file or directory under the store gone between being listed and read.
        gone = re.compile(r"(stat: cannot statx? |find: )'/data/store/[^']+': No such file or directory")
        assert got.returncode == 0 or errors and all(gone.fullmatch(e) for e in errors), (got.returncode, got.stderr)
        out, vanished = got.stdout, len(errors) if got.returncode else 0
    else:
        out, vanished = inside(listing), 0
    kinds = {}
    for line in out.splitlines():
        size, path = line.split(" ", 1)
        parent = path.rsplit("/", 2)[-2]
        kind = parent if parent in ("log", "manifest", "segment", "index", "vectors") else "other"
        count, total = kinds.get(kind, (0, 0))
        kinds[kind] = (count + 1, total + int(size))
    return kinds, vanished

def said_stored(counted_):
    kinds, vanished = counted_
    each = ", ".join(f"{kind} {n} files {b} bytes" for kind, (n, b) in sorted(kinds.items()))
    return f"{sum(n for n, _ in kinds.values())} files {sum(b for _, b in kinds.values())} bytes ({each})" + (f", {vanished} vanished while counted" if vanished else "")

def queued(label):
    """What the node said of its opens taking turns, since it was made."""
    logs = subprocess.run(["docker", "logs", CONTAINER], capture_output=True, text=True, errors="replace")
    waited = []
    for line in (logs.stdout + logs.stderr).splitlines():
        if "waiting in line" in line or "waiting for room to replay" in line or "replaying the backlog" in line:
            try:
                said = json.loads(line)
                fields = said["fields"]
                waited.append(f"{said['timestamp'][11:23]} {fields.get('tenant')} {fields['message']} {fields.get('waited', '')}".strip())
            except (ValueError, KeyError):
                waited.append(line[:200])
    behind = sum("waiting" in line for line in waited)
    print(f"QUEUE {label}: {behind} waits said; " + " | ".join(waited), flush=True)
    queues[label] = behind

queues = {}

def published(label, rows):
    """The last sample before the tenant appears in the gauges, and the first
    with it: anonymous memory, and what the allocator holds resident and in use."""
    at = next((i for i, r in enumerate(rows) if r[2].get("vellev_tenants_resident_bytes", 0) > 100 << 20), None)
    unflushed = max((r[2].get("vellev_unflushed_bytes", 0) for r in rows), default=0) >> 20
    def said(r):
        allocator = lambda kind: r[2].get(f"vellev_allocator_{kind}_bytes", 0) >> 20
        return f"at {r[0]}s anon={r[1]} resident={allocator('resident')} allocated={allocator('allocated')}"
    if at is None or at == 0:
        print(f"PUBLISH {label}: the tenant never appeared; last {said(rows[-1]) if rows else 'no sample'}; unflushed seen {unflushed}", flush=True)
        return
    print(f"PUBLISH {label}: before {said(rows[at - 1])} | at {said(rows[at])} | unflushed seen {unflushed}", flush=True)

def restarts(starts=RESTARTS, label="RESTART", more=False):
    """Each start is a life. Nothing warms a tenant the node writes for, so one
    write of 10 rows opens it; no other load."""
    global next_first
    killed_in = 0
    for n in range(1, starts + 1):
        died.clear()
        stop = threading.Event()
        seen = list(lots())
        said_before = len(opening_said())
        print(f"{label} {n}: stored before {said_stored(stored())}", flush=True)
        subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
        watched = threading.Thread(target=sample, args=(stop,), daemon=True)
        watched.start()
        began, opened, first = time.time(), None, next_first
        wrote = {}
        next_first += 10
        while time.time() - began < WATCH and not died.is_set():
            if opened is None and call("GET", "/health/ready", timeout=5)[0] == 200:
                # Every tenant is opened at once, by a write to each.
                answers = {}
                def ask(name):
                    asked = time.time() - began
                    status, said = call("POST", f"/v1/tenants/{name}/changes", changes(first, 10, small), 60)
                    answers[name] = status
                    print(f"WRITE {label} {n}: {name} status {status} asked at {asked:.1f}s answered at {time.time() - began:.1f}s {said[:160] if status != 200 else b''!r}", flush=True)
                asking = [threading.Thread(target=ask, args=(name,)) for name in names if name not in wrote]
                for one_ in asking:
                    one_.start()
                for one_ in asking:
                    one_.join()
                for name, status in answers.items():
                    if status == 200:
                        wrote[name] = time.time() - began
                        acked[name].append((first, 10))
                        print(f"{label} {n}: {name} took a write after {wrote[name]:.1f}s", flush=True)
                if len(wrote) == len(names):
                    opened = max(wrote.values())
            died.wait(2)
        stop.set()
        watched.join()
        life = lives[-1]
        peak = max((r[1] for r in life["rows"]), default=0)
        published(f"{label} {n}", life["rows"])
        most = lambda gauge: max((r[2].get(gauge, 0) for r in life["rows"]), default=0) >> 20
        replayed = f"unflushed {most('vellev_unflushed_bytes')}MiB, flush build {most('vellev_flush_build_bytes')}MiB, tenant {most('vellev_tenants_resident_bytes')}MiB"
        took = "never" if opened is None else f"after {opened:.1f}s"
        said = f"killed after {life['ran']:.1f}s" if life["died"] else f"still up after {life['ran']:.1f}s"
        killed_in += life["died"]
        events = life.get("events", {})
        last.update(peak=peak, opened=opened, died=life["died"], memory_peak=life.get("memory_peak"),
                    oom=events.get("oom"), oom_kill=events.get("oom_kill"))
        now = lots()
        built, done_ = now[0] - seen[0], now[1] - seen[1]
        seen[:] = now
        print(f"{label} {n}: {said}, peak anon {peak}MiB, write taken {took}; most seen: {replayed}; lots built {built}, committed {done_}; {state()}", flush=True)
        print(f"{label} {n}: memory.peak {last['memory_peak']}MiB (file cache included), memory.events oom {last['oom']} "
              f"oom_kill {last['oom_kill']}, as last read{' before it died' if life['died'] else ''}", flush=True)
        # A node still up may still be writing as this is counted.
        print(f"{label} {n}: stored after {said_stored(stored(live=not life['died']))}{'' if life['died'] else ', the node still up'}", flush=True)
        if label.startswith(("P-", "F-")):
            trace(label, life, opened, said_before)
            queued(label)
        # The last is left as it is, so that its rows are counted on the node
        # in its own memory.
        if n == starts and not more:
            break
        if not life["died"]:
            subprocess.run(["docker", "kill", CONTAINER], check=True, capture_output=True)
        # Its leases run out.
        time.sleep(35)
    return killed_in

def checkpoints():
    """A new one means what had to be replayed was flushed."""
    return int(inside("find /data/store -path '*/manifest/*' -type f | wc -l").strip())

def helped(label, flush_rows):
    """A start at UNSTICK memory: a read opens the tenant, then one 10-row write
    is sent. Whether a checkpoint was committed, and after which of the two."""
    global next_first
    remake(int(UNSTICK.rstrip("g")), flush_rows)
    before = checkpoints()
    died.clear()
    stop = threading.Event()
    subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
    watched = threading.Thread(target=sample, args=(stop,), daemon=True)
    watched.start()
    began, opened, after_read, wrote = time.time(), None, None, None
    while time.time() - began < 200 and not died.is_set() and opened is None:
        if call("POST", f"/v1/tenants/{names[0]}/collections/docs/list", json.dumps({"limit": 1}).encode(), 120)[0] == 200:
            opened = time.time() - began
        died.wait(1)
    died.wait(45)
    if not died.is_set():
        after_read = checkpoints() - before
    while time.time() - began < 320 and not died.is_set() and wrote is None:
        if call("POST", f"/v1/tenants/{names[0]}/changes", changes(next_first, 10, small), 120)[0] == 200:
            wrote = time.time() - began
            acked[names[0]].append((next_first, 10))
        next_first += 10
        died.wait(2)
    died.wait(45)
    stop.set()
    watched.join()
    life = lives[-1]
    peak = max((r[1] for r in life["rows"]), default=0)
    died_ = life["died"]
    total = checkpoints() - before
    print(f"UNSTICK {label}: at {UNSTICK}, flush rows {flush_rows or 'as set'}, opened after {opened}, new checkpoints after the read {after_read}, "
          f"10-row write taken after {wrote}, new checkpoints in all {total}, peak anon {peak}MiB, died {died_}; {state()}", flush=True)
    if not died_:
        subprocess.run(["docker", "kill", CONTAINER], check=True, capture_output=True)
    time.sleep(35)
    return total > 0

def unstick():
    """More memory alone first; if that flushed nothing, more memory and a low
    flush threshold. Then 2 GiB again, as before."""
    if not helped("more memory", ""):
        helped("more memory and a low flush threshold", "20000")
    remake(int(NODE_GB))

def missing():
    lost = 0
    for name in names:
        seen, mark = set(), None
        while True:
            ask = {"limit": 500, **({"after": mark} if mark else {})}
            status, said = call("POST", f"/v1/tenants/{name}/collections/docs/list", json.dumps(ask).encode())
            if status in (429, 503):
                time.sleep(1); continue
            assert status == 200, (status, said[:300])
            rows = json.loads(said)["objects"]
            seen.update(row["id"] for row in rows)
            if len(rows) < 500:
                break
            mark = rows[-1]["id"]
        lost += len({ident(n) for first, c in acked[name] for n in range(first, first + c)} - seen)
    return lost

def counted():
    try:
        return missing()
    except Exception as e:
        print(f"ROWS NOT COUNTED: {e!r:.300}", flush=True)
        return -1

def copies(order):
    """The looping node's data and database, copied while it is stopped, and
    each arm run on a copy of just that: A with freed pages handed back at
    once, B without."""
    global next_first
    looping = restarts(3, "BEFORE", more=True)
    print(f"LOOPING {looping} of 3 starts killed at {NODE_GB}g", flush=True)
    if looping != 3:
        sys.exit("NOT LOOPING: no arm was run")
    database, failed = os.environ["db"], []
    def sql(said):
        subprocess.run(["docker", "exec", "pg", "psql", "-q", "-v", "ON_ERROR_STOP=1", "-U", "vellev", "-d", "postgres", "-c", said],
                       check=True, capture_output=True)
    def volumes(said):
        subprocess.run(["docker", "run", "--rm", "-u", "0", "-v", "data:/data", "-v", "snap:/snap", "--entrypoint", "sh", IMAGE, "-c", said],
                       check=True, capture_output=True)
    volumes("cp -a /data/. /snap/")
    sql(f"create database snap_db template {database}")
    at_copy, at_next = list(acked[names[0]]), next_first
    print(f"COPIED: {sum(c for _, c in at_copy)} rows accepted; "
          f"{inside('find /data/store -type f | wc -l').strip()} files in the store", flush=True)
    for arm in order:
        subprocess.run(["docker", "rm", "-f", CONTAINER], check=True, capture_output=True)
        volumes("find /data -mindepth 1 -delete && cp -a /snap/. /data/")
        sql(f"drop database {database} with (force)")
        sql(f"create database {database} template snap_db")
        subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", shell=True, check=True)
        acked[names[0]][:] = at_copy
        next_first = at_next
        setting = "dirty_decay_ms:0,muzzy_decay_ms:0" if arm == "A" else ""
        # P is the fix as built into PRODUCT, nothing set; the others are IMAGE.
        # Q is the fix as it was at the earlier head, on the same copy.
        os.environ["image"] = {"P": os.environ["PRODUCT"], "Q": os.environ["OTHER"]}.get(arm, IMAGE)
        remake(int(NODE_GB), malloc=setting)
        before, kills, came = checkpoints(), 0, False
        print(f"ARM {arm}: setting {setting or 'none'}, rows accepted before {sum(c for _, c in at_copy)}, "
              f"{inside('find /data/store -type f | wc -l').strip()} files in the store", flush=True)
        for start in range(1, 6):
            if restarts(1, f"{arm}-START-{start}", more=True):
                kills += 1
            else:
                came = True
                break
        saved = checkpoints() - before
        print(f"ARM {arm}: killed {kills}, came up {came}, new checkpoints {saved}", flush=True)
        if arm == "P" and not came:
            # Does the data fit 2 GiB at all once nothing is waiting: opened
            # and flushed on 8 GiB, then started twice on 2.
            remake(8)
            # A write, so that the writer opens and commits what it replays.
            on_8 = restarts(1, "P-ON-8G", more=True)
            print(f"ARM P: on 8 GiB killed {on_8} times, new checkpoints {checkpoints() - before}", flush=True)
            remake(int(NODE_GB))
            print(f"ARM P: flushed, then killed in {restarts(2, 'P-FLUSHED', more=True)} of 2 starts on {NODE_GB} GiB", flush=True)
        how = "its own settings"
        if arm == "C":
            print("\n".join(logged()), flush=True)
        if came and arm == "A":
            remake(int(NODE_GB))
            stayed = 2 - restarts(2, "A-NORMAL")
            print(f"ARM A: on the normal settings up in {stayed} of 2 starts", flush=True)
            how = "the normal settings"
        subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
        for _ in range(600):
            if call("GET", "/health/ready", timeout=5)[0] == 200 or "running=false" in state():
                break
            time.sleep(0.5)
        lost = counted()
        if lost < 0:
            subprocess.run(["docker", "update", "--memory=8g", "--memory-swap=8g", CONTAINER], check=True, capture_output=True)
            subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
            time.sleep(15)
            lost, how = counted(), "8 GiB of memory"
        print(f"ARM {arm}: rows accepted {sum(c for _, c in acked[names[0]])}, missing {lost}, counted on {how}; {state()}", flush=True)
        if arm == "P" and (kills or not came or saved < 1):
            failed.append(f"the fix was killed {kills} times, came up {came}, saved {saved} checkpoints")
        if lost:
            failed.append(f"arm {arm}: {lost} rows missing")
    if failed:
        sys.exit("FAILED: " + "; ".join(failed))

PEAK_MOST = 1843
# memory.peak at or past this is near the node's 2,048 MiB.
NEAR_LIMIT = 1945

def first_starts(order):
    """Copies taken before anything is started on what was left; each gets one
    first start. P is PRODUCT, M is IMAGE (main). W is the way out: PRODUCT on
    UNSTICK_GB until what waits is committed, then two starts at NODE_GB. A P copy passes if its write is
    answered, the node is never killed, no acknowledged row is missing and the
    sampled anonymous memory stays at or under PEAK_MOST MiB. One that would
    pass, but whose memory.peak is near the limit, or met it, or was never
    read, is UNSETTLED: the samples can miss a short spike."""
    global next_first
    assert set(order) <= {"P", "M", "F", "W"}, order
    database, results = os.environ["db"], []
    def sql(said):
        subprocess.run(["docker", "exec", "pg", "psql", "-q", "-v", "ON_ERROR_STOP=1", "-U", "vellev", "-d", "postgres", "-c", said],
                       check=True, capture_output=True)
    def volumes(said):
        subprocess.run(["docker", "run", "--rm", "-u", "0", "-v", "data:/data", "-v", "snap:/snap", "--entrypoint", "sh", IMAGE, "-c", said],
                       check=True, capture_output=True)
    subprocess.run(["docker", "rm", "-f", CONTAINER], check=True, capture_output=True)
    volumes("cp -a /data/. /snap/")
    sql(f"create database snap_db template {database}")
    at_copy, at_next = {name: list(acked[name]) for name in names}, next_first
    print(f"COPIED before any start: {sum(c for spans in at_copy.values() for _, c in spans)} rows accepted", flush=True)
    for n, arm in enumerate(order, 1):
        subprocess.run(["docker", "rm", "-f", CONTAINER], capture_output=True)
        volumes("find /data -mindepth 1 -delete && cp -a /snap/. /data/")
        sql(f"drop database {database} with (force)")
        sql(f"create database {database} template snap_db")
        subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", shell=True, check=True)
        for name in names:
            acked[name][:] = at_copy[name]
        next_first = at_next
        print(f"COPY {arm}-FIRST-{n}: {said_backlog()}", flush=True)
        logs = stored()[0].get("log")
        first_logs = globals().setdefault("LOGS", logs)
        print(f"DATA {arm}-FIRST-{n}: log files and bytes {logs}{'' if logs == first_logs else ' VOID: not the first copy data'}", flush=True)
        if arm == "W":
            verdict = way_out(f"W-{n}")
            lost = counted() if "running=false" not in state() else -1
            if lost < 0:
                subprocess.run(["docker", "update", "--memory=8g", "--memory-swap=8g", CONTAINER], check=True, capture_output=True)
                subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
                time.sleep(35)
                lost = counted()
            print(f"COPY W-FIRST-{n}: {verdict} missing={lost}", flush=True)
            results.append((arm, verdict, lost))
            continue
        os.environ["image"] = {"P": os.environ["PRODUCT"], "F": os.environ["FIXED"]}.get(arm, IMAGE)
        remake(int(NODE_GB))
        label = f"{arm}-FIRST-{n}"
        # Left running: its rows are counted on it.
        restarts(1, label)
        first = dict(last)
        waiting = max((r[2].get("vellev_unflushed_bytes", 0) for r in lives[-1]["rows"]), default=0) >> 20
        if waiting and abs(waiting - BACKLOG["mib"]) > 4:
            print(f"DATA {arm}-FIRST-{n}: VOID: {waiting} MiB waiting, not {BACKLOG['mib']}", flush=True)
        # Counted on the node as it is; a dead one is given 8 GiB to count on.
        lost, how = -1, "its own memory"
        if "running=false" not in state():
            lost = counted()
        if lost < 0:
            subprocess.run(["docker", "update", "--memory=8g", "--memory-swap=8g", CONTAINER], check=True, capture_output=True)
            subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
            time.sleep(35)
            lost, how = counted(), "8 GiB of memory"
        ok = (not first["died"] and first["opened"] is not None and lost == 0
              and first["peak"] <= PEAK_MOST and not first["oom_kill"])
        top = first["memory_peak"]
        verdict = "FAIL" if not ok else "UNSETTLED" if top is None or top >= NEAR_LIMIT or first["oom"] != 0 else "PASS"
        print(f"COPY {label}: {verdict} memory_peak={top}MiB oom={first['oom']} oom_kill={first['oom_kill']} killed={first['died']} write_answered={first['opened'] is not None} "
              f"peak={first['peak']}MiB missing={lost} counted_on={how}", flush=True)
        results.append((arm, verdict, lost))
    # QUEUED=1: the case is about opens taking turns, and a copy of the fix in
    # which none waited shows nothing about that.
    if os.environ.get("QUEUED"):
        fixed = [label for label in queues if label.startswith("P-")]
        waited = [label for label in fixed if queues[label]]
        print(f"QUEUED: opens waited their turn in {len(waited)} of {len(fixed)} copies of the fix", flush=True)
        if len(waited) != len(fixed) or not fixed:
            results.append(("P", "FAIL", 0))
    for arm, name in (("M", "main"), ("P", "8547a5f9"), ("F", "8547a5f9 keeping the one log"), ("W", "the way out")):
        mine = [verdict for a, verdict, _ in results if a == arm]
        print(f"FIRST {name}: {mine.count('PASS')} passed, {mine.count('UNSETTLED')} unsettled, "
              f"{mine.count('FAIL')} failed, of {len(mine)} copies", flush=True)
    if any(lost != 0 for _, _, lost in results) or any(v != "PASS" for a, v, _ in results if a in ("P", "W")):
        sys.exit("FAILED: a copy of the fix or of the way out failed or is unsettled, or rows are missing or uncounted")

def way_out(label):
    """One start of the fix with more memory until a checkpoint is committed,
    then NODE_GB again: PASS if neither of two starts is killed."""
    os.environ["image"] = os.environ["PRODUCT"]
    committed = False
    def manifests():
        return {name: int(inside(f"find /data/store/{name} -path '*/manifest/*' -type f | wc -l").strip()) for name in names}
    for gb in (int(os.environ.get("UNSTICK_GB") or "4"), 8):
        # A low flush threshold, or a tenant with little waiting opens and
        # commits nothing.
        remake(gb, "1000")
        before = manifests()
        restarts(1, f"{label}-ON-{gb}G")
        saved = {name: n - before[name] for name, n in manifests().items()}
        print(f"WAYOUT {label}: at {gb} GiB with flush rows 1000, killed={last['died']} new checkpoints by tenant {saved}", flush=True)
        # Every tenant, or what is left waiting is opened again at 2 GiB.
        committed = all(saved.values()) and not last["died"]
        subprocess.run(["docker", "kill", CONTAINER], capture_output=True)
        time.sleep(35)
        if committed:
            break
    if not committed:
        print(f"WAYOUT {label}: FAIL, nothing committed", flush=True)
        return "FAIL"
    remake(int(NODE_GB))
    killed_ = restarts(2, f"{label}-BACK")
    verdict = "FAIL" if killed_ else "PASS"
    print(f"WAYOUT {label}: {verdict}, killed in {killed_} of 2 starts on {NODE_GB} GiB after committing at {gb} GiB", flush=True)
    return verdict

# A node's share for one tenant at the default 60% of NODE_GB, and what the
# 15,390-row write is reckoned at, as be9ddd52 says in refusing 20 rows more.
SHARE_BYTES = NODE_MEMORY * (1 << 30) * 60 // 100
CAP_WRITE = 134_309_052 * 15390 // 15410
WAITING = {"A": 15390, "B": 0, "C": 1925, "W": 30500}

def three_states(order):
    """One published tenant, three states of it: A with the write at the cap
    waiting, C with one of about 16 MiB, B with nothing. A's and C's writes are
    taken by a NODE_GB node that holds the tenant. Then first starts on copies,
    in the order given."""
    global next_first
    database, gb = os.environ["db"], NODE_MEMORY
    os.environ["image"] = os.environ["PRODUCT"]
    def sql(said):
        subprocess.run(["docker", "exec", "pg", "psql", "-q", "-v", "ON_ERROR_STOP=1", "-U", "vellev", "-d", "postgres", "-c", said],
                       check=True, capture_output=True)
    def volumes(said):
        subprocess.run(["docker", "run", "--rm", "-u", "0", "-v", "data:/data", "-v", "snap:/snap", "--entrypoint", "sh", IMAGE, "-c", said],
                       check=True, capture_output=True)
    def take(state_):
        subprocess.run(["docker", "rm", "-f", CONTAINER], capture_output=True)
        volumes(f"rm -rf /snap/{state_} && mkdir -p /snap/{state_} && cp -a /data/. /snap/{state_}/")
        sql(f"create database snap_{state_.lower()} template {database}")
    def put_back(state_):
        subprocess.run(["docker", "rm", "-f", CONTAINER], capture_output=True)
        volumes(f"find /data -mindepth 1 -delete && cp -a /snap/{state_}/. /data/")
        sql(f"drop database {database} with (force)")
        sql(f"create database {database} template snap_{state_.lower()}")
    take("B")
    kept = {"B": ({name: list(acked[name]) for name in names}, next_first)}
    # LADDER_MIB: one size with nothing waiting, so only state B.
    ladder = int(os.environ.get("LADDER_MIB") or "0")
    # LADDER_WAITING: state W is B with that many writes taken and none flushed.
    waiting = int(os.environ.get("LADDER_WAITING") or "0")
    if waiting:
        put_back("B")
        for name in names:
            acked[name][:] = kept["B"][0][name]
        inside("; ".join(f"chmod 555 {b}" for b in blocks))
        remake(int(os.environ.get("BACKLOG_GB") or NODE_MEMORY))
        up()
        for i in range(waiting):
            start = 1_000_000 + i * 15250
            for _ in range(20):
                status, said = call("POST", f"/v1/tenants/{names[0]}/changes", changes(start, 15250, pool), 300)
                if status == 200:
                    break
                print(f"STATE W: write {i + 1} answered {status} {said[:300]!r}", flush=True)
                time.sleep(3)
            if status != 200:
                sys.exit("STOPPED: a write to be left waiting was not taken")
            acked[names[0]].append((start, 15250))
        now = gauges()
        print(f"STATE W: {waiting} writes left waiting; unflushed {now.get('vellev_unflushed_bytes', 0) >> 20} MiB; "
              f"held {now.get('vellev_tenants_resident_bytes', 0) >> 20} MiB", flush=True)
        subprocess.run(["docker", "kill", CONTAINER], capture_output=True)
        inside("; ".join(f"chmod 755 {b}" for b in blocks))
        time.sleep(35)
        take("W")
        kept["W"] = ({name: list(acked[name]) for name in names}, next_first)
    for state_ in () if ladder else ("A", "C"):
        rows = WAITING[state_]
        put_back("B")
        for name in names:
            acked[name][:] = kept["B"][0][name]
        inside("; ".join(f"chmod 555 {b}" for b in blocks))
        remake(gb)
        died.clear()
        stop = threading.Event()
        subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
        watched = threading.Thread(target=sample, args=(stop,), daemon=True)
        watched.start()
        began, status, said, refusals = time.time(), None, b"", 0
        while time.time() - began < 600 and not died.is_set() and refusals < 10:
            if call("GET", "/health/ready", timeout=5)[0] != 200:
                time.sleep(1)
                continue
            # A small read first opens the tenant, so the write meets a node holding it.
            listed = call("POST", f"/v1/tenants/{names[0]}/collections/docs/list", json.dumps({"limit": 1}).encode(), 60)[0]
            held = gauges().get("vellev_tenants_resident_bytes", 0)
            if listed != 200 or not held:
                time.sleep(2)
                continue
            if status is None:
                # Opened for writes, by a small one, before the one in question.
                opened = call("POST", f"/v1/tenants/{names[0]}/changes", changes(4_000_000, 1, small), 60)
                print(f"STATE {state_}: the node holds the tenant at {held} bytes ({held >> 20} MiB); a one-row write: {opened[0]}", flush=True)
                if opened[0] == 200:
                    acked[names[0]].append((4_000_000, 1))
                else:
                    refusals += 1
                    print(f"STATE {state_}: one-row write refused {opened[0]} {opened[1][:300]!r}", flush=True)
                    time.sleep(3)
                    continue
            before = steady(f"{state_} before its write")
            status, said = call("POST", f"/v1/tenants/{names[0]}/changes", changes(1_000_000, rows, pool), 300)
            now = gauges()
            print(f"STATE {state_}: the write answered {status} {said[:400] if status != 200 else b''!r}; held just before {before} bytes, just after {now.get('vellev_tenants_resident_bytes', 0)}", flush=True)
            if state_ == "A" and status != 200:
                stop.set()
                sys.exit("STOPPED: the write at the cap was refused; no first starts")
            print(f"STATE {state_}: {rows} rows: {status} {said[:400] if status != 200 else b''!r}; unflushed {now.get('vellev_unflushed_bytes', 0) >> 20}MiB; "
                  f"held {now.get('vellev_tenants_resident_bytes', 0) >> 20}MiB; "
                  f"refusal counters { {k: v for k, v in now.items() if k.startswith('vellev_writes_held')} }", flush=True)
            if status == 200:
                break
            refusals += 1
            time.sleep(3)
        stop.set()
        watched.join()
        peak = max((r[1] for r in lives[-1]["rows"]), default=0)
        print(f"STATE {state_}: taken={status == 200}; node {'died' if died.is_set() else 'up'}; peak anon {peak}MiB; {state()}", flush=True)
        if status == 200:
            acked[names[0]].append((1_000_000, rows))
        subprocess.run(["docker", "kill", CONTAINER], capture_output=True)
        inside("; ".join(f"chmod 755 {b}" for b in blocks))
        if status == 200:
            time.sleep(35)
            take(state_)
            kept[state_] = ({name: list(acked[name]) for name in names}, next_first)
    results, missing_figures = [], []
    for n, arm in enumerate(order, 1):
        if arm not in kept:
            continue
        put_back(arm)
        subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", shell=True, check=True)
        for name in names:
            acked[name][:] = kept[arm][0][name]
        next_first = kept[arm][1]
        label = f"{arm}-FIRST-{n}"
        print(f"DATA {label}: log files and bytes {stored()[0].get('log')}", flush=True)
        remake(gb)
        len_before = len(lives)
        restarts(1, label)
        first = dict(last)
        if ladder:
            began = int(lives[len_before]["began"] * 1000)
            print(f"BEGAN {label} {began}", flush=True)
            logs = subprocess.run(["docker", "logs", CONTAINER], capture_output=True, text=True, errors="replace")
            marks = [line[5:] for line in (logs.stdout + logs.stderr).splitlines() if line.startswith("MARK ")]
            for line in marks:
                print(f"MARKS {label} {line}", flush=True)
        seen = max((r[2].get("vellev_unflushed_bytes", 0) for r in lives[-1]["rows"]), default=0) >> 20
        lost, how = -1, "its own memory"
        if "running=false" not in state():
            lost = counted()
        if lost < 0:
            subprocess.run(["docker", "update", "--memory=8g", "--memory-swap=8g", CONTAINER], check=True, capture_output=True)
            subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
            time.sleep(35)
            lost, how = counted(), "8 GiB of memory"
        print(f"COPY {label}: killed={first['died']} write_answered={first['opened'] is not None} peak={first['peak']}MiB "
              f"oom={first['oom']} oom_kill={first['oom_kill']} unflushed_seen={seen}MiB missing={lost} counted_on={how}", flush=True)
        results.append((arm, first["died"], lost, first["opened"] is not None))
        if ladder:
            said_held = max((r[2].get("vellev_tenants_resident_bytes", 0) for r in lives[len_before]["rows"]), default=0) >> 20
            took = "never" if first["opened"] is None else f"{first['opened']:.1f}s"
            if not first["peak"]:
                missing_figures.append(f"{label}: peak")
            if not first["died"] and (not said_held or first["opened"] is None):
                missing_figures.append(f"{label}: size or time to open")
            opens = sum(" open: " in m for m in marks)
            def at(text):
                return [int(m.split()[0]) for m in marks if text in m]
            want = 2 if os.environ.get("LAST_READS") else 1
            why = []
            if opens != want:
                why.append(f"{opens} opens, not {want}")
            if os.environ.get("LAST_READS"):
                begins, ends, asked, gone, writes = (at("copy: load begins"), at("copy: load ends"),
                                                     at("writer: asked for"), at("writer: copy gone"), at("writer: load begins"))
                if not (begins and asked and ends and begins[0] <= min(asked) < ends[0]):
                    why.append("the write did not arrive during the preload")
                if not (gone and writes and ends and ends[0] <= gone[0] <= writes[0]):
                    why.append("the copy was not seen let go before the writer loaded")
            elif at("copy: load begins") or len(at("writer: load begins")) < 1:
                why.append("not one writer load alone")
            if why and not first["died"]:
                missing_figures.append(f"{label}: VOID, {'; '.join(why)}")
            print(f"LOADS {label}: {opens} opens; copy {len(at('copy: load begins'))}, writer {len(at('writer: load begins'))}; {'; '.join(why) or 'as predicted'}", flush=True)
            if not marks:
                missing_figures.append(f"{label}: log marks")
            logs_waiting = sorted({m.split("waiting: ")[1].split()[0] for m in marks if "waiting: " in m})
            if arm == "W" and str(waiting) not in logs_waiting:
                missing_figures.append(f"{label}: VOID, not {waiting} logs to replay")
            print(f"LADDERSTART {ladder} {n}: published {PUBLISHED['bytes'] >> 20} MiB, server said {said_held or 'nothing'} MiB; "
                  f"{'KILLED' if first['died'] else 'up'}; peak anon {first['peak']} MiB; opened {took}; logs replayed {logs_waiting or 'none'}; rows missing {lost}", flush=True)
    for arm in "ABCW":
        mine = [r for r in results if r[0] == arm]
        if ladder and not mine:
            continue
        print(f"FIRST {arm} ({WAITING[arm]} rows waiting): killed {sum(r[1] for r in mine)} of {len(mine)}", flush=True)
    if any(r[2] != 0 for r in results):
        sys.exit("FAILED: rows are missing or uncounted")
    if ladder:
        killed_ = sum(r[1] for r in results)
        unanswered = sum(not r[3] and not r[1] for r in results)
        print(f"LADDER {ladder}: {PUBLISHED['bytes'] >> 20} MiB held; {len(results)} first starts, killed {killed_}, "
              f"refused or unanswered {unanswered}, figures missing {missing_figures}", flush=True)
        if len(results) != len(order) or killed_ or unanswered or missing_figures:
            sys.exit("FAILED: the tenant did not reopen on every first start")

if died.is_set() and os.environ.get("THREE_STATES"):
    time.sleep(35)
    held = PUBLISHED["bytes"]
    print(f"GATE: {held} bytes published; with the write at the cap {held + CAP_WRITE} of the share's {SHARE_BYTES}", flush=True)
    ladder = int(os.environ.get("LADDER_MIB") or "0")
    if ladder:
        if abs((held >> 20) - ladder) > 40:
            print(f"OUTAGE VOID: {held >> 20} MiB published, not about {ladder}", flush=True)
            sys.exit(2)
    elif held + CAP_WRITE > SHARE_BYTES or held < 1050 << 20:
        print("OUTAGE VOID: the published tenant is not one the write at the cap fits beside", flush=True)
        sys.exit(2)
    try:
        three_states(os.environ["FIRST_STARTS"])
    finally:
        print(f"TOOK {(time.time() - STARTED) / 60:.0f} minutes in the harness", flush=True)
    print("COPIES done", flush=True)
    done.set()
    sys.exit(2 if crashed else 0)

if died.is_set() and os.environ.get("FIRST_STARTS"):
    time.sleep(35)
    try:
        first_starts(os.environ["FIRST_STARTS"])
    finally:
        print(f"TOOK {(time.time() - STARTED) / 60:.0f} minutes in the harness", flush=True)
    print("COPIES done", flush=True)
    done.set()
    sys.exit(2 if crashed else 0)

if died.is_set() and os.environ.get("COPIES"):
    time.sleep(35)
    copies(os.environ["COPIES"])
    print("COPIES done", flush=True)
    done.set()
    sys.exit(2 if crashed else 0)

if died.is_set():
    # Started again for the rows it had acknowledged, after its leases run out.
    time.sleep(35)
    inside("mv /data/prof/* /data/first/ 2>/dev/null; true")
if died.is_set() and UNSTICK:
    looping = restarts(3, "BEFORE", more=True)
    print(f"LOOPING {looping} of 3 starts killed at {NODE_GB}g", flush=True)
    if looping == 3 and UNSTICK == "lots":
        alone = 2
        if os.environ.get("DECAY") == "zero":
            # The same data under a node made to hand freed pages back at once,
            # first without lots, to tell which of the two does what.
            remake(int(NODE_GB), malloc="dirty_decay_ms:0,muzzy_decay_ms:0")
            print(subprocess.run(["docker", "inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}", CONTAINER], capture_output=True, text=True).stdout.split("_RJEM_MALLOC_CONF=")[1].split()[0], flush=True)
            alone = restarts(2, "HANDED-BACK-ALONE", more=True)
        if alone == 2:
            # The same node and data: the file turns the patched open on.
            inside("touch /data/lots")
            restarts()
            print("\n".join(logged()))
        else:
            print("HANDED BACK ALONE ended the loop: lots not tried on this node", flush=True)
    elif looping == 3:
        unstick()
        restarts()
    else:
        print("NOT LOOPING: this run did not reach the state the case is about", flush=True)
elif died.is_set() and RESTARTS:
    restarts()
elif died.is_set():
    subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
    for _ in range(600):
        if call("GET", "/health/ready", timeout=5)[0] == 200:
            break
        time.sleep(0.5)
    print(f"RESTARTED {state()}", flush=True)
    # Watched again: whether it lives through opening what it was killed with.
    died.clear()
    threading.Thread(target=sample, daemon=True).start()
restored = time.time()
taken = {}
while not RESTARTS and len(taken) < TENANTS and time.time() - restored < 900:
    for name in names:
        if name in taken:
            continue
        status, _ = call("POST", f"/v1/tenants/{name}/changes", changes(next_first, 10, small), 60)
        if status == 200:
            acked[name].append((next_first, 10))
            taken[name] = time.time() - restored
    time.sleep(5)
time.sleep(60)
done.set()
after = gauges()
segments = inside("find /data/store -path '*/segment/*' -type f | wc -l").strip()

for n, life in enumerate(lives, 1):
    print(f"LIFE {n} killed={life['died']} watched={life['ran']:.1f}s peak_anon={max((r[1] for r in life['rows']), default=0)}MiB", flush=True)


running = killed

def started():
    subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
    for _ in range(600):
        if call("GET", "/health/ready", timeout=5)[0] == 200 or "running=false" in state():
            break
        time.sleep(0.5)


lost = -1
if "running=false" in state():
    started()
if "running=false" not in state():
    lost = counted()
if lost >= 0:
    print("ROWS COUNTED in the node's own memory", flush=True)
else:
    print(f"DEAD AGAIN or uncounted in its own memory: {state()}; given 8 GiB to count its rows", flush=True)
    subprocess.run(["docker", "update", "--memory=8g", "--memory-swap=8g", CONTAINER], check=True, capture_output=True)
    if "running=false" in state():
        started()
    lost = counted()
peak = int(cgroup("memory.peak") or 0)
print(f"after counting rows: {state()}", flush=True)
print(f"OUTAGE store={STORE} kind={KIND} rows_per_write={count} writes={statuses} slowest_write={slowest:.0f}s reads={reads} slowest_read={slowest_read:.1f}s")
print(f"OUTAGE store={STORE} kind={KIND} acked_rows={sum(c for spans in acked.values() for _, c in spans)} missing={lost} "
      f"peak_anon_in_outage={during >> 20}MiB peak_anon={peak_anon >> 20}MiB memory_peak={peak >> 20}MiB spare={int(os.environ.get("NODE_GB", "2")) * 1024 - (peak >> 20)}MiB {running}")
print(f"OUTAGE store={STORE} kind={KIND} after_restore: tenants_taking_writes={len(taken)}/{TENANTS} last_after={max(taken.values(), default=-1):.0f}s segment_files={segments} {after}")
ok = (lost == 0 and len(taken) == TENANTS and "oomkilled=false running=true restarts=0" == running and int(segments) > 0
      and not died.is_set() and not any(life["died"] for life in lives) and 0 not in statuses and set(reads) == {200})
print("OUTAGE", "PASS" if ok else "LOOK", f"store={STORE} kind={KIND}")
why, notes = judge(lives, crashed)
for note in notes:
    print(f"SAMPLER {note}", flush=True)
if why:
    print(f"OUTAGE VOID: {why}", flush=True)
    sys.exit(2)
