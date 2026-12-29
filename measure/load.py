"""Load for DW-1170's second memory run (DESIGN-2.md) against one local vellev
node, made-up data only. Each of 64 tenants writes one row every 2 s; before the
throttle all writes stop, and once the proxy refuses log puts all 64 send one
large batch at once.

load.py MODE BASE METRICS SECONDS CONTAINER OUT.json [CONTROL THROTTLE_SECONDS THROTTLE_AT]
MODE: throttle      make the load, throttle the proxy's log puts; writes OUT.json and OUT.sum.json
      verify        every row checked against OUT.json
      drop | alter  spoil one acknowledged row, to show verify sees it

THROTTLE_SECONDS 0 makes the small writes only.
507 and 413 are final: the batch is not sent again and must not be held.
Anything else but 200 is sent again under the same name, and counted.
"""
import base64, concurrent.futures, http.client, json, os, random, statistics, struct, subprocess, sys
import threading, time, urllib.error, urllib.request, uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rows as row_check

mode, BASE, METRICS, SECONDS, CONTAINER, OUT = sys.argv[1:7]
CONTROL, THROTTLE, THROTTLE_AT = (sys.argv[7:10] + ["", "0", "0"])[:3]
SECONDS, THROTTLE, THROTTLE_AT = float(SECONDS), float(THROTTLE), float(THROTTLE_AT)
KEY = "dev-key"
DIMS = 768
TENANTS = 64
SMALL, LARGE = 1, 300  # rows; the large batch is about 1.4 MiB, its real size reported
EVERY = 2  # seconds between one tenant's small writes, and the embedding tenant's
# No write in flight for this long before the throttle starts.
PAUSE = 5.2
FINAL = {507, 413}


def call(method, path, body=None, timeout=60, named=None):
    headers = {"authorization": "Bearer " + KEY, "content-type": "application/json"}
    # Every write is named, the same name on every try, as the client does.
    if named:
        headers["x-vellev-request"] = named
    req = urllib.request.Request(BASE + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read(), r.headers
    except urllib.error.HTTPError as e:
        return e.code, e.read(), e.headers


WORDS = [f"w{i}" for i in range(20000)]


def text(rng):
    return " ".join(rng.choice(WORDS) for _ in range(110))


def vector(rng):
    return base64.b64encode(struct.pack(f"<{DIMS}f", *(rng.uniform(-1, 1) for _ in range(DIMS)))).decode()


# Everything sent follows from this seed, so verify makes the same rows again.
rng = random.Random(1)
ROWS = [(text(rng), vector(rng)) for _ in range(1000)]
# Row bodies made once; only ids differ between requests.
POOL = [json.dumps({"body": t}) + ',"vector":"' + v + '"' for t, v in ROWS]
QUERY = vector(rng)
EMB_TEXTS = [text(rng) for _ in range(8)]


def uid(tenant, n):
    return f"{tenant:08x}-0000-4000-8000-{n:012x}"


def upsert(tenant, n, properties):
    return '{"op":"upsert","collection":"docs","id":"%s","properties":%s}' % (uid(tenant, n), properties)


def batch(tenant, start, count):
    changes = ",".join(upsert(tenant, n, POOL[n % len(POOL)]) for n in range(start, start + count))
    return ('{"changes":[' + changes + ']}').encode()


SCHEMA = {"name": "docs", "properties": [{"name": "body", "data_type": "text", "searchable": True}],
          "embedding": {"provider": "none", "model": "client", "dimensions": DIMS}}


def pages(name):
    """Every row the collection holds, vector included."""
    after = None
    while True:
        ask = {"limit": 1000, "vectors": True, "vector_format": "base64", **({"after": after} if after else {})}
        for _ in range(600):
            status, body, headers = call("POST", f"/v1/tenants/{name}/collections/docs/list", json.dumps(ask).encode(), 600)
            if status not in (429, 503):
                break
            time.sleep(float(headers.get("retry-after") or 1))
        assert status == 200, (status, body[:300])
        answer = json.loads(body)
        yield from answer["objects"]
        after = answer.get("next")
        if not after:
            return


def check_tenant(state, name):
    """(line to print, rows wrong in any way) for one tenant."""
    t = int(name[1:])
    return row_check.check(name, state["acked"][name], state["refused"][name], state["unknown"][name],
                           pages(name), lambda n: ROWS[n % len(ROWS)], lambda n: uid(t, n))


if mode == "verify":
    state = json.load(open(OUT))
    bad = 0
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        for line, wrong_here in pool.map(lambda name: check_tenant(state, name), state["acked"]):
            print(line, flush=True)
            bad += wrong_here
    # The embedding tenant writes the same eight ids over and over, a number in
    # front of each text: each holds the last acknowledged write or a later one.
    emb = state["emb"]
    held = {row["id"]: row for row in pages("emb")}
    missing = wrong = 0
    for i, words in enumerate(EMB_TEXTS):
        row = held.get(uid(9, i))
        if row is None:
            missing += 1
            continue
        first, _, rest = row["properties"].get("body", "").partition(" ")
        number_ok = first.isdigit() and emb["acked"] <= int(first) <= emb["sent"] if emb["acked"] else True
        if not (rest == words if emb["acked"] else row["properties"]["body"] == words) or not number_ok or not row.get("vector_base64"):
            wrong += 1
    print(f"emb: held {len(held)} missing {missing} wrong {wrong}", flush=True)
    bad += missing + wrong
    print("VERIFY", "FAILED" if bad else "OK")
    sys.exit(1 if bad else 0)

if mode in ("drop", "alter"):
    state = json.load(open(OUT))
    first, count = state["acked"]["t1"][0 if mode == "drop" else -1]
    start = first if mode == "drop" else first + count - 1
    assert mode == "drop" or start != state["acked"]["t1"][0][0], "only one acknowledged row to spoil"
    if mode == "drop":
        change = '{"op":"delete","collection":"docs","id":"%s"}' % uid(1, start)
    else:
        words, sent = ROWS[start % len(ROWS)]
        change = upsert(1, start, json.dumps({"body": words + " altered"}) + ',"vector":"' + sent + '"')
    named = str(uuid.uuid4())
    for _ in range(600):
        status, reply, headers = call("POST", "/v1/tenants/t1/changes", ('{"changes":[' + change + ']}').encode(), 600, named)
        if status not in (429, 503):
            break
        time.sleep(float(headers.get("retry-after") or 1))
    print(mode, uid(1, start), status, reply[:200])
    sys.exit(0 if status == 200 else 1)

assert mode == "throttle", mode
names = [f"t{t}" for t in range(1, TENANTS + 1)]
for name in names:
    assert call("PUT", f"/v1/tenants/{name}")[0] < 300
    s, b, _ = call("PUT", f"/v1/tenants/{name}/collections/docs", json.dumps(SCHEMA).encode())
    assert s < 300, b
assert call("PUT", "/v1/tenants/emb")[0] < 300
local = dict(SCHEMA, embedding={"provider": "local", "model": "BAAI/bge-base-en-v1.5", "dimensions": DIMS, "properties": ["body"]})
s, b, _ = call("PUT", "/v1/tenants/emb/collections/docs", json.dumps(local).encode())
assert s < 300, b
EMB = ('{"changes":[' + ",".join(upsert(9, i, json.dumps({"body": w})) for i, w in enumerate(EMB_TEXTS)) + ']}').encode()
# The model is fetched and loaded before the clock starts.
for _ in range(60):
    s, b, _ = call("POST", "/v1/tenants/emb/changes", EMB, 600, str(uuid.uuid4()))
    if s == 200:
        break
    print("warming", s, b[:200])
    time.sleep(2)
assert s == 200, "the model never answered"

stop = threading.Event()
done = threading.Event()
lock = threading.Lock()
last_acked = {}  # tenant: when its last acknowledgement came
acked = {n: [] for n in names}
refused = {n: [] for n in names}
unknown = {n: [] for n in names}
emb = {"acked": 0, "sent": 0}
status_counts = {"write": {}, "search": {}, "embed": {}}
lost = {"write_no_reply": 0, "search_no_reply": 0, "embed_no_reply": 0}
throttle = {"asked": THROTTLE, "started": None}
pause = threading.Event()  # writes stop before the throttle
release = threading.Event()  # the proxy refuses: the large batches are sent
over = threading.Event()  # the throttle has ended
emb_idle = threading.Event()
emb_pause = threading.Event()  # the embedding tenant stops first
waiting = set()  # tenants that have stopped, with no write in flight
large = {}  # tenant: when its large batch was first sent, and every answer to it
acked_before = {}  # tenant: its last acknowledgement before the throttle
latency = []


def counted(kind, status):
    with lock:
        status_counts[kind][str(status)] = status_counts[kind].get(str(status), 0) + 1


def send(name, count, n, named, body, answers):
    """One try. True when the batch is answered for good."""
    began = time.time()
    try:
        status, reply, headers = call("POST", f"/v1/tenants/{name}/changes", body, named=named)
    except (OSError, http.client.HTTPException):
        # A dropped connection is recorded as status 0 and ends the held span
        # like an answer: what the node holds after it is not known.
        if answers is not None:
            answers.append([time.time(), 0])
        with lock:
            lost["write_no_reply"] += 1
        stop.wait(0.5)
        return False
    if answers is not None:
        answers.append([time.time(), status])
    counted("write", status)
    if status == 200 or status in FINAL:
        if status == 200:
            if not stop.is_set():  # an answer awaited past the end is not a write under load
                last_acked[name] = time.time()
            acked[name].append((n, count))
            latency.append(time.time() - began)
        else:
            refused[name].append((n, count))
        return True
    if status not in (429, 503):
        print("write", name, status, reply[:200], flush=True)
    stop.wait(float(headers.get("retry-after") or 1))
    return False


def write(name, count, n, body=None, answers=None):
    """A batch of count rows from row n, again under one name until it is
    answered for good. False if the load ended first."""
    named = str(uuid.uuid4())
    body = body or batch(int(name[1:]), n, count)
    while not stop.is_set():
        if send(name, count, n, named, body, answers):
            return True
    unknown[name].append((n, count))
    return False


def writer(name):
    n, sent_large = 0, not THROTTLE
    while not stop.is_set():
        if pause.is_set() and not sent_large:
            # Made before the wait, so that all 64 are sent at once.
            body = batch(int(name[1:]), n, LARGE)
            with lock:
                waiting.add(name)
            while not release.wait(0.05):
                if stop.is_set():
                    return
            large[name] = {"sent": time.time(), "answers": []}
            if not write(name, LARGE, n, body, large[name]["answers"]):
                return
            n, sent_large = n + LARGE, True
            continue
        began = time.time()
        if not write(name, SMALL, n):
            return
        n += SMALL
        (stop if sent_large else pause).wait(max(0, EVERY - (time.time() - began)))


def searcher():
    body = ('{"text":"w1 w2 w3","vector":"%s","limit":10}' % QUERY).encode()
    i = 0
    while not stop.is_set():
        i += 1
        began = time.time()
        try:
            status, _, _ = call("POST", f"/v1/tenants/t{i % TENANTS + 1}/collections/docs/hybrid", body)
            counted("search", status)
        except (OSError, http.client.HTTPException):
            lost["search_no_reply"] += 1
        stop.wait(max(0, 0.2 - (time.time() - began)))


def embedder():
    n = 0
    while not stop.is_set():
        if emb_pause.is_set() and not over.is_set():
            emb_idle.set()
            over.wait(0.1)
            continue
        began = time.time()
        n += 1
        # New text each time, or nothing is embedded.
        body = EMB.replace(b'"body": "', b'"body": "%d ' % n)
        assert body != EMB
        emb["sent"] = n
        try:
            s, _, _ = call("POST", "/v1/tenants/emb/changes", body, named=str(uuid.uuid4()))
            counted("embed", s)
            if s == 200:
                emb["acked"] = n
        except (OSError, http.client.HTTPException):
            lost["embed_no_reply"] += 1
        (stop if over.is_set() else emb_pause).wait(max(0, EVERY - (time.time() - began)))


samples, cgroup, fine = [], [], []
# The two figures read together for limits 6 and 7.
FIGURES = {"vellev_allocator_allocated_bytes": "allocated", "vellev_unflushed_rows": "unflushed_rows"}


def figures():
    """Every 0.1 s from the start of the pause until the throttle ends, and once
    a second otherwise."""
    last = 0.0
    while not done.is_set():
        fast = pause.is_set() and not over.is_set()
        now = time.time()
        if now - last < (0.1 if fast else 1):
            done.wait(0.01)
            continue
        last = now
        row = {"at": now, "fast": fast, "allocated": None, "unflushed_rows": None}
        try:
            with urllib.request.urlopen(METRICS + "/metrics", timeout=2) as r:
                for line in r.read().decode().splitlines():
                    key, _, value = line.rpartition(" ")
                    if key in FIGURES:
                        row[FIGURES[key]] = float(value)
        except (OSError, http.client.HTTPException, ValueError):
            pass
        row["took"] = time.time() - now
        fine.append(row)


def inspect(what):
    return subprocess.run(["docker", "inspect", "-f", what, CONTAINER], capture_output=True, text=True).stdout.strip()


def read_cgroup():
    """The node's cgroup, read from the host every 0.2 s."""
    with open(f"/proc/{inspect('{{.State.Pid}}')}/cgroup") as f:
        at_dir = "/sys/fs/cgroup" + f.read().split("::", 1)[1].strip()
    while not done.is_set():
        now = time.time()
        row = {"t": round(now - began, 2)}
        try:
            with open(at_dir + "/memory.stat") as f:
                for line in f:
                    key, value = line.split()
                    if key in ("anon", "file", "kernel"):
                        row["cg_" + key] = int(value)
            with open(at_dir + "/memory.current") as f:
                row["cg_current"] = int(f.read())
            cgroup.append(row)
        except OSError:
            pass
        done.wait(max(0, 0.2 - (time.time() - now)))


def sample():
    """The node's own figures, asked every second."""
    keep = ("unflushed", "hard_line", "merges_stopped", "lease_changes", "tenants_let_go", "writes_")
    while not done.is_set():
        now = time.time()
        row = {"t": round(now - began, 2)}
        try:
            with urllib.request.urlopen(METRICS + "/metrics", timeout=2) as r:
                for line in r.read().decode().splitlines():
                    if not line.startswith("#") and any(k in line for k in keep) and "_bucket" not in line:
                        key, value = line.rsplit(" ", 1)
                        row[key.removeprefix("vellev_")] = float(value)
            samples.append(row)
        except (OSError, http.client.HTTPException):
            pass
        done.wait(max(0, 1 - (time.time() - now)))


def throttler():
    """Once, at THROTTLE_AT or as soon after as all 64 have had a write
    acknowledged: stop the writes, wait until none is in flight and then PAUSE
    more, throttle, and let the large batches go."""
    if not THROTTLE:
        return
    while time.time() - began < THROTTLE_AT or sum(1 for spans in acked.values() if spans) < TENANTS:
        if stop.wait(0.1):
            return
    # The embedding tenant first: its write can take seconds, and the others'
    # last acknowledgements must not age while it is awaited.
    emb_pause.set()
    while not emb_idle.is_set():
        if stop.wait(0.05):
            return
    pause.set()
    while len(waiting) < TENANTS:
        if stop.wait(0.05):
            return
    if stop.wait(PAUSE):
        return
    acked_before.update(last_acked)
    throttle["started"] = time.time() - began
    urllib.request.urlopen(urllib.request.Request(f"{CONTROL}/throttle?seconds={THROTTLE}", method="POST"), timeout=10).read()
    release.set()
    stop.wait(THROTTLE)
    over.set()


def watch():
    # KILL_AT: the harness's own test of the restart path, on the load's clock.
    kill_at = float(os.environ.get("KILL_AT") or 0)
    while not done.is_set():
        if kill_at and time.time() - began >= kill_at:
            subprocess.run(["docker", "kill", CONTAINER], capture_output=True)
            kill_at = 0
        if inspect("{{.State.Running}}") != "true":
            print("CONTAINER STOPPED at", round(time.time() - began, 1), flush=True)
            stop.set()
            done.set()
        done.wait(1)


began = time.time()
writers = [threading.Thread(target=writer, args=(n,)) for n in names]
others = [threading.Thread(target=f) for f in (searcher, embedder, read_cgroup, sample, figures, throttler, watch)]
for th in writers + others:
    th.start()
while time.time() - began < SECONDS and not stop.is_set():
    time.sleep(0.5)
took = time.time() - began
stop.set()
for th in writers:
    th.join()
done.set()
for th in others:
    th.join()


def pct(values, p):
    values = sorted(values)
    return values[int(p * (len(values) - 1))] if values else None


times = [s["t"] for s in cgroup]
summary = {
    "cgroup_first": times[0] if times else None, "cgroup_last": times[-1] if times else None,
    "cgroup_gap": max((b - a for a, b in zip(times, times[1:])), default=None),
    "last_acked": last_acked,
    "began": began, "took": took, "rows": sum(c for spans in acked.values() for _, c in spans),
    "batch_bytes": [len(batch(1, 0, SMALL)), len(batch(1, 0, LARGE))], "throttle": throttle,
    "readings": len([f for f in fine if f["fast"]]),
    "reading_took": statistics.median([f["took"] for f in fine if f["fast"]] or [0]),
    "peak_anon": max((s.get("cg_anon", 0) for s in cgroup), default=0),
    "peak_current": max((s.get("cg_current", 0) for s in cgroup), default=0),
    "cgroup_samples": len(cgroup), "statuses": status_counts, "lost": lost,
    "write_p50": pct(latency, .5), "write_p99": pct(latency, .99),
    "last_metrics": samples[-1] if samples else {},
}
json.dump({"acked": acked, "refused": refused, "unknown": unknown, "emb": emb, "samples": samples, "cgroup": cgroup,
           "fine": fine, "large": large, "acked_before": acked_before}, open(OUT, "w"))
json.dump(summary, open(OUT.removesuffix(".json") + ".sum.json", "w"))
print("SUMMARY", json.dumps(summary), flush=True)
