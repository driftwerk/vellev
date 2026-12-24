"""Every flush refused by the store while many tenants keep writing (DW-1052).

outage.py BASE METRICS EMBED CONTAINER KIND IMAGE
KIND: made (the largest write, its vectors still to be made) | supplied (the largest
body, its vectors with it).
"""
import base64, json, random, struct, subprocess, sys, threading, time, urllib.request, urllib.error, uuid

BASE, METRICS, EMBED, CONTAINER, KIND, IMAGE = sys.argv[1:7]
TENANTS, OUTAGE = 20, 300
rng = random.Random(1)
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

def changes(first, count, pool):
    return ('{"changes":[' + ",".join(
        '{"op":"upsert","collection":"docs","id":"%s","properties":%s}' % (ident(n), pool[n % len(pool)])
        for n in range(first, first + count)) + ']}').encode()

def gauges():
    out = {}
    try:
        with urllib.request.urlopen(METRICS + "/metrics", timeout=5) as r:
            for line in r.read().decode().splitlines():
                if line.startswith(("vellev_unflushed_bytes", "vellev_writes_held", "vellev_flush", "vellev_segments")) and "_bucket" not in line:
                    name, value = line.rsplit(" ", 1)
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
def sample():
    global peak_anon
    while not done.is_set():
        for line in cgroup("memory.stat").splitlines():
            key, value = line.split()
            if key == "anon":
                peak_anon = max(peak_anon, int(value))
        done.wait(0.2)

names = [f"t{t}" for t in range(TENANTS)]
embedding = ({"provider": "http", "url": "http://embed:8000", "model": "fake", "dimensions": 1536} if KIND == "made"
             else {"provider": "none", "model": "client", "dimensions": 768})
vector = base64.b64encode(struct.pack("<768f", *(rng.uniform(-1, 1) for _ in range(768)))).decode()
if KIND == "made":
    pool, count = [json.dumps({"body": text(940)}) for _ in range(500)], 30500
else:
    pool, count = [json.dumps({"body": text(700)}) + ',"vector":"' + vector + '"' for _ in range(500)], 7000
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

# A plain file where each partition's segments would go: every flush fails, the log is still written.
dirs = [d for d in inside("find /data/store -type d -name log").split() if d.split("/")[3] in names]
assert len(dirs) == TENANTS, dirs
blocks = [d.rsplit("/", 1)[0] + "/segment" for d in dirs]
inside("; ".join(f"test ! -e {b} && touch {b}" for b in blocks))

threading.Thread(target=sample).start()
# The largest write the node accepts.
while True:
    status, said = call("POST", f"/v1/tenants/{names[0]}/changes", changes(1000, count, pool))
    print(f"first of {count} rows: {status} {said[:200] if status != 200 else b''!r}", flush=True)
    if status != 413:
        break
    count -= 500
if status == 200:
    acked[names[0]].append((1000, count))

statuses, slowest, reads, slowest_read = {}, 0.0, {}, 0.0
lock = threading.Lock()
until = time.time() + OUTAGE
start = threading.Barrier(TENANTS)
def writer(t):
    global slowest
    name, first = names[t], 100_000
    body, named = changes(first, count, pool), str(uuid.uuid4())
    start.wait()
    while time.time() < until:
        began = time.time()
        status, _ = call("POST", f"/v1/tenants/{name}/changes", body, named=named)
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
    while time.time() < until:
        began = time.time()
        ask = json.dumps({"limit": 5}).encode()
        status, _ = call("POST", f"/v1/tenants/{names[i % TENANTS]}/collections/docs/list", ask, 60)
        reads[status] = reads.get(status, 0) + 1
        slowest_read = max(slowest_read, time.time() - began)
        i += 1
        time.sleep(0.5)

threads = [threading.Thread(target=writer, args=(t,)) for t in range(TENANTS)] + [threading.Thread(target=reader)]
for th in threads: th.start()
while time.time() < until:
    time.sleep(30)
    print(f"outage: anon peak {peak_anon >> 20}MiB writes {statuses} {gauges()}", flush=True)
for th in threads: th.join()
during = peak_anon
print(f"segment blocks still plain files: {inside('; '.join(f'test -f {b} && echo y' for b in blocks)).split().count('y')}/{TENANTS}")

inside("; ".join(f"rm {b}" for b in blocks))
restored = time.time()
taken = {}
next_first = 5_000_000
while len(taken) < TENANTS and time.time() - restored < 900:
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

running = subprocess.run(["docker", "inspect", "-f", "oomkilled={{.State.OOMKilled}} running={{.State.Running}} restarts={{.RestartCount}}", CONTAINER], capture_output=True, text=True).stdout.strip()
peak = int(cgroup("memory.peak") or 0)
lost = missing()
print(f"OUTAGE kind={KIND} rows_per_write={count} writes={statuses} slowest_write={slowest:.0f}s reads={reads} slowest_read={slowest_read:.1f}s")
print(f"OUTAGE kind={KIND} acked_rows={sum(c for spans in acked.values() for _, c in spans)} missing={lost} "
      f"peak_anon_in_outage={during >> 20}MiB peak_anon={peak_anon >> 20}MiB memory_peak={peak >> 20}MiB spare={2048 - (peak >> 20)}MiB {running}")
print(f"OUTAGE kind={KIND} after_restore: tenants_taking_writes={len(taken)}/{TENANTS} last_after={max(taken.values(), default=-1):.0f}s segment_files={segments} {after}")
ok = (lost == 0 and len(taken) == TENANTS and "oomkilled=false running=true restarts=0" == running and int(segments) > 0
      and 0 not in statuses and set(reads) == {200})
print("OUTAGE", "PASS" if ok else "LOOK", f"kind={KIND}")
