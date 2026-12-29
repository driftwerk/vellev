"""Load for DW-1170 against one local vellev node, made-up data only. Copied
from DW-1052's harness and changed to 64 tenants and a throttle.

load.py MODE BASE METRICS SECONDS CONTAINER OUT.json [CONTROL THROTTLE_SECONDS THROTTLE_AT]
MODE: throttle      make the load, throttle the proxy's log puts; writes OUT.json and OUT.sum.json
      verify        every row checked against OUT.json
      drop | alter  spoil one acknowledged row, to show verify sees it

507 and 413 are final: the batch is not sent again and must not be held.
Anything else but 200 is sent again under the same name, and counted.
"""
import array, base64, concurrent.futures, http.client, json, math, os, random, struct, subprocess, sys
import threading, time, urllib.error, urllib.request, uuid

mode, BASE, METRICS, SECONDS, CONTAINER, OUT = sys.argv[1:7]
CONTROL, THROTTLE, THROTTLE_AT = (sys.argv[7:10] + ["", "0", "0"])[:3]
SECONDS, THROTTLE, THROTTLE_AT = float(SECONDS), float(THROTTLE), float(THROTTLE_AT)
KEY = "dev-key"
DIMS = 768
TENANTS = 64
PER_REQUEST = 210  # about 1 MiB; the real size is reported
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


def floats(b64):
    a = array.array("f")
    a.frombytes(base64.b64decode(b64))
    return a


def same_vector(held, sent):
    """The same bits, or the same direction where the store keeps unit length."""
    if held == sent:
        return True
    a, b = floats(held or ""), floats(sent)
    if len(a) != len(b):
        return False
    la, lb = math.sqrt(sum(x * x for x in a)), math.sqrt(sum(x * x for x in b))
    return la > 0 and lb > 0 and all(abs(x / la - y / lb) < 1e-5 for x, y in zip(a, b))


def check_tenant(state, name):
    """(line to print, rows wrong in any way) for one tenant."""
    t = int(name[1:])
    acked_spans = state["acked"][name]
    # Every batch of a run holds the same number of rows, so a row's batch
    # is found by its number without listing every number sent.
    spans = acked_spans + state["refused"][name] + state["unknown"][name]
    per = spans[0][1] if spans else 1
    kind = {first: "refused" for first, _ in state["refused"][name]}
    kind.update({first: "unknown" for first, _ in state["unknown"][name]})
    kind.update({first: "acked" for first, _ in acked_spans})
    acked = sum(c for _, c in acked_spans)
    unknown = sum(c for _, c in state["unknown"][name])
    seen = set()
    acked_held = unknown_held = wrong = refused_held = unsent = 0
    for row in pages(name):
        i = int(row["id"][-12:], 16)
        was = kind.get(i - i % per)
        if was is None or row["id"] != uid(t, i) or i in seen:
            unsent += 1
            continue
        seen.add(i)
        words, sent = ROWS[i % len(ROWS)]
        if row["properties"] != {"body": words} or not same_vector(row.get("vector_base64"), sent):
            wrong += 1
        acked_held += was == "acked"
        unknown_held += was == "unknown"
        refused_held += was == "refused"
    missing = acked - acked_held
    line = (f"{name}: acked {acked} held {len(seen) + unsent} missing {missing} wrong {wrong} "
            f"refused_yet_held {refused_held} never_sent_yet_held {unsent} "
            f"unanswered {unknown} of which held {unknown_held}")
    return line, missing + wrong + refused_held + unsent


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
    start, _ = state["acked"]["t1"][0 if mode == "drop" else -1]
    start += mode == "alter"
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
in_flight = set()
throttle = {"asked": THROTTLE, "started": None, "writers_acked_before": 0, "in_flight_at_start": 0}
latency = []


def counted(kind, status):
    with lock:
        status_counts[kind][str(status)] = status_counts[kind].get(str(status), 0) + 1


def writer(name):
    t, n, named = int(name[1:]), 0, None
    while not stop.is_set():
        named = named or str(uuid.uuid4())
        body = batch(t, n, PER_REQUEST)
        began = time.time()
        in_flight.add(name)
        try:
            status, reply, headers = call("POST", f"/v1/tenants/{name}/changes", body, named=named)
        except (OSError, http.client.HTTPException):
            with lock:
                lost["write_no_reply"] += 1
            stop.wait(0.5)
            continue
        finally:
            in_flight.discard(name)
        counted("write", status)
        if status == 200 or status in FINAL:
            if status == 200:
                if not stop.is_set():  # an answer awaited past the end is not a write under load
                    last_acked[name] = time.time()
                acked[name].append((n, PER_REQUEST))
                latency.append(time.time() - began)
            else:
                refused[name].append((n, PER_REQUEST))
            n += PER_REQUEST
            named = None
        else:
            if status not in (429, 503):
                print("write", name, status, reply[:200], flush=True)
            stop.wait(float(headers.get("retry-after") or 1))
    if named is not None:
        unknown[name].append((n, PER_REQUEST))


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
            else:
                stop.wait(1)
        except (OSError, http.client.HTTPException):
            lost["embed_no_reply"] += 1
            stop.wait(1)


samples, cgroup = [], []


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
    """Once, at THROTTLE_AT or as soon after as all writers have had a write
    acknowledged."""
    while THROTTLE and not done.is_set():
        writing = sum(1 for spans in acked.values() if spans)
        if time.time() - began >= THROTTLE_AT and writing == TENANTS:
            throttle["writers_acked_before"] = writing
            throttle["in_flight_at_start"] = len(in_flight)
            throttle["started"] = time.time() - began
            urllib.request.urlopen(urllib.request.Request(f"{CONTROL}/throttle?seconds={THROTTLE}", method="POST"), timeout=10).read()
            return
        done.wait(0.2)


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
others = [threading.Thread(target=f) for f in (searcher, embedder, read_cgroup, sample, throttler, watch)]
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
    "batch_bytes": len(batch(1, 0, PER_REQUEST)), "throttle": throttle,
    "peak_anon": max((s.get("cg_anon", 0) for s in cgroup), default=0),
    "peak_current": max((s.get("cg_current", 0) for s in cgroup), default=0),
    "cgroup_samples": len(cgroup), "statuses": status_counts, "lost": lost,
    "write_p50": pct(latency, .5), "write_p99": pct(latency, .99),
    "last_metrics": samples[-1] if samples else {},
}
json.dump({"acked": acked, "refused": refused, "unknown": unknown, "emb": emb, "samples": samples, "cgroup": cgroup}, open(OUT, "w"))
json.dump(summary, open(OUT.removesuffix(".json") + ".sum.json", "w"))
print("SUMMARY", json.dumps(summary), flush=True)
