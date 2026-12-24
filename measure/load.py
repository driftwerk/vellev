"""Load for DW-1052 against one local vellev node, made-up data only.

load.py MODE BASE METRICS SECONDS CONTAINER OUT.json
MODE: burst | steady | production | verify (verify reads OUT.json)
"""
import json, random, struct, subprocess, sys, threading, time, urllib.request, urllib.error, base64, http.client, uuid

mode, BASE, METRICS, SECONDS, CONTAINER, OUT = sys.argv[1:7]
SECONDS = float(SECONDS)
KEY = "dev-key"
DIMS = 768
RUN = random.getrandbits(32)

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

rng = random.Random(1)
# Row bodies made once; only ids differ between requests.
POOL = [json.dumps({"body": text(rng)}) + ',"vector":"' + vector(rng) + '"' for _ in range(1000)]
QUERY = vector(rng)

def uid(tenant, n):
    return f"{tenant:08x}-0000-4000-8000-{n:012x}"

def batch(tenant, start, count):
    changes = ",".join(
        '{"op":"upsert","collection":"docs","id":"%s","properties":%s}' % (uid(tenant, n), POOL[n % len(POOL)])
        for n in range(start, start + count))
    return ('{"changes":[' + changes + ']}').encode()

SCHEMA = {"name": "docs", "properties": [{"name": "body", "data_type": "text", "searchable": True}],
          "embedding": {"provider": "none", "model": "client", "dimensions": DIMS}}

def listed(name):
    """Every id the collection holds, page by page."""
    seen, after = set(), None
    while True:
        ask = {"limit": 500, **({"after": after} if after else {})}
        status, body, headers = call("POST", f"/v1/tenants/{name}/collections/docs/list", json.dumps(ask).encode(), 600)
        if status in (429, 503):
            time.sleep(float(headers.get("retry-after") or 1)); continue
        assert status == 200, (status, body[:300])
        rows = json.loads(body)["objects"]
        seen.update(row["id"] for row in rows)
        if len(rows) < 500:
            return seen
        after = rows[-1]["id"]

if mode == "verify":
    state = json.load(open(OUT))
    bad = 0
    for name, spans in state["acked"].items():
        t = int(name[1:])
        seen = listed(name)
        wanted = {uid(t, i) for start, n in spans for i in range(start, start + n)}
        missing = len(wanted - seen)
        print(f"{name}: acked {len(wanted)} held {len(seen)} acked and missing {missing}", flush=True)
        bad += missing
    print("VERIFY", "FAILED" if bad else "OK")
    sys.exit(1 if bad else 0)

tenants, per_request, pause, search_rate = {
    "burst": (3, 250, 0.0, 5), "steady": (3, 250, 250 * 3 / 860, 5), "production": (1, 100, 1.0, 20)}[mode]
limit = {"production": 64000, "steady": 280000 // 3}.get(mode)
if __import__("os").environ.get("LIMIT"):
    limit = int(__import__("os").environ["LIMIT"])
if __import__("os").environ.get("NOLIMIT"):
    limit = None

for t in range(1, tenants + 1):
    assert call("PUT", f"/v1/tenants/t{t}")[0] < 300
    s, b, _ = call("PUT", f"/v1/tenants/t{t}/collections/docs", json.dumps(SCHEMA).encode())
    assert s < 300, b
assert call("PUT", "/v1/tenants/emb")[0] < 300
local = dict(SCHEMA, embedding={"provider": "local", "model": "BAAI/bge-base-en-v1.5", "dimensions": DIMS, "properties": ["body"]})
s, b, _ = call("PUT", "/v1/tenants/emb/collections/docs", json.dumps(local).encode())
assert s < 300, b
EMB = ('{"changes":[' + ",".join('{"op":"upsert","collection":"docs","id":"%s","properties":{"body":"%s"}}' % (uid(9, i), text(rng)) for i in range(8)) + ']}').encode()
# The model is fetched and loaded before the clock starts.
for _ in range(60):
    s, b, _ = call("POST", "/v1/tenants/emb/changes", EMB, 600, str(uuid.uuid4()))
    if s == 200: break
    print("warming", s, b[:200]); time.sleep(2)

stop = threading.Event()
done = threading.Event()
acked = {f"t{t}": [] for t in range(1, tenants + 1)}
stats = {"refused": 0, "errors": 0, "searches": 0, "search_errors": 0, "embeds": 0, "latency": [], "search_latency": []}
# Every write and search tried: (seconds since the load began, seconds it took, status).
timed = {"write": [], "search": []}

def writer(t):
    n = int(__import__("os").environ.get("OFFSET", "0"))
    named = None
    while not stop.is_set() and (limit is None or n < limit):
        named = named or str(uuid.uuid4())
        body = batch(t, n, per_request)
        began = time.time()
        try:
            status, reply, headers = call("POST", f"/v1/tenants/t{t}/changes", body, named=named)
        except (OSError, http.client.HTTPException):
            timed["write"].append((round(began - START, 3), round(time.time() - began, 4), 0))
            stats["errors"] += 1; time.sleep(0.5); continue
        timed["write"].append((round(began - START, 3), round(time.time() - began, 4), status))
        if status == 200:
            acked[f"t{t}"].append((n, per_request)); n += per_request; named = None
            stats["latency"].append(time.time() - began)
            stop.wait(max(0, pause - (time.time() - began)))
        elif status in (429, 503):
            stats["refused"] += 1
            stop.wait(float(headers.get("retry-after") or 1))
        else:
            stats["errors"] += 1; print("write", status, reply[:200]); stop.wait(1)

def searcher():
    body = ('{"text":"w1 w2 w3","vector":"%s","limit":10}' % QUERY).encode()
    i = 0
    # Searches go on through a quiet end.
    while not (done if float(__import__("os").environ.get("QUIET", "0")) else stop).is_set():
        i += 1
        began = time.time()
        try:
            status, _, _ = call("POST", f"/v1/tenants/t{i % tenants + 1}/collections/docs/hybrid", body)
            stats["searches" if status == 200 else "search_errors"] += 1
            timed["search"].append((round(began - START, 3), round(time.time() - began, 4), status))
            if status == 200: stats["search_latency"].append(time.time() - began)
        except (OSError, http.client.HTTPException):
            stats["search_errors"] += 1
        stop.wait(max(0, 1 / search_rate - (time.time() - began)))

def embedder():
    n = 0
    while not stop.is_set():
        n += 1
        # New text each time, or nothing is embedded.
        body = EMB.replace(b'"body":"', b'"body":"%d ' % n)
        try:
            s, _, _ = call("POST", "/v1/tenants/emb/changes", body, named=str(uuid.uuid4()))
            if s == 200: stats["embeds"] += 1
            else: stop.wait(1)
        except (OSError, http.client.HTTPException):
            stop.wait(1)

samples = []
def sample():
    keep = ("unflushed", "memory", "writes_", "flush_build", "resident", "hard_line", "merge", "segment", "cache", "segments", "allocator", "tenants", "shadow")
    while not done.is_set():
        row = {"t": round(time.time() - START, 2)}
        try:
            with urllib.request.urlopen(METRICS + "/metrics", timeout=2) as r:
                for line in r.read().decode().splitlines():
                    if not line.startswith("#") and any(k in line for k in keep) and "_bucket" not in line:
                        name, value = line.rsplit(" ", 1)
                        row[name.removeprefix("vellev_")] = float(value)
        except (OSError, http.client.HTTPException):
            pass
        got = subprocess.run(["docker", "exec", CONTAINER, "cat", "/sys/fs/cgroup/memory.stat"], capture_output=True, text=True)
        for line in got.stdout.splitlines():
            if line.split()[0] in ("anon", "file", "file_dirty", "file_mapped", "kernel"):
                row["cg_" + line.split()[0]] = int(line.split()[1])
        # CPU throttling and waits on the CPU and the disk, both running totals.
        got = subprocess.run(["docker", "exec", CONTAINER, "sh", "-c", "cd /sys/fs/cgroup; cat cpu.stat; for f in cpu io memory; do sed -n \"s/^some .*total=/$f.pressure /p\" $f.pressure; done"], capture_output=True, text=True)
        for line in got.stdout.splitlines():
            parts = line.split()
            if len(parts) == 2 and parts[0] in ("usage_usec", "throttled_usec", "cpu.pressure", "io.pressure", "memory.pressure"):
                row["cg_" + parts[0]] = int(parts[1])
        samples.append(row)
        if subprocess.run(["docker", "inspect", "-f", "{{.State.Running}}", CONTAINER], capture_output=True, text=True).stdout.strip() != "true":
            print("CONTAINER STOPPED at", row["t"]); stop.set(); done.set()
        done.wait(0.5)

threads = [threading.Thread(target=writer, args=(t,)) for t in range(1, tenants + 1)]
threads += [threading.Thread(target=f) for f in (searcher, embedder, sample)]
began = START = time.time()
for th in threads: th.start()
writers = threads[:tenants]
while time.time() - began < SECONDS and not stop.is_set() and any(w.is_alive() for w in writers):
    time.sleep(0.5)
took = time.time() - began
stop.set()
quiet = float(__import__("os").environ.get("QUIET", "0"))
if quiet:
    for th in threads[:tenants] + [threads[-2]]: th.join()
    print("LOAD STOPPED, no writes from here", flush=True)
    stopped = time.time()
    while time.time() - stopped < quiet and not done.is_set():
        if samples:
            x = samples[-1]
            print(f"after {time.time() - stopped:.0f}s: anon {x.get('cg_anon', 0) >> 20}MiB "
                  f"allocated {int(x.get('allocator_allocated_bytes', 0)) >> 20}MiB", flush=True)
        done.wait(60)
done.set()
for th in threads: th.join()

def pct(values, p):
    values = sorted(values)
    return round(values[int(p * (len(values) - 1))], 3) if values else None

rows = sum(n for spans in acked.values() for _, n in spans)
json.dump({"acked": acked, "samples": samples, "timed": timed, "began": START}, open(OUT, "w"))
peak = max((s.get("cg_anon", 0) for s in samples), default=0) >> 20
print(f"mode {mode} took {took:.0f}s rows {rows} ({rows / took:.0f}/s) peak_anon {peak}MiB "
      f"refused {stats['refused']} errors {stats['errors']} searches {stats['searches']} search_errors {stats['search_errors']} embeds {stats['embeds']} "
      f"write p50/p99 {pct(stats['latency'], .5)}/{pct(stats['latency'], .99)} search p50/p99 {pct(stats['search_latency'], .5)}/{pct(stats['search_latency'], .99)}")
