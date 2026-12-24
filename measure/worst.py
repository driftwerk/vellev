"""The worst case of "the bound plus one write" (DW-1052): fill, then the largest write
the node accepts, its vectors still to be made.

worst.py BASE METRICS EMBED CONTAINER CHUNKS
CHUNKS: how many writes of about 20 MiB are held before the large one is let in.
"""
import base64, json, random, struct, subprocess, sys, threading, time, urllib.request, urllib.error, uuid

BASE, METRICS, EMBED, CONTAINER, CHUNKS = sys.argv[1:6]
CHUNKS = int(CHUNKS)
rng = random.Random(1)
WORDS = [f"w{i}" for i in range(20000)]

def call(method, path, body=None, timeout=900):
    headers = {"authorization": "Bearer dev-key", "content-type": "application/json",
               "x-vellev-request": str(uuid.uuid4())}
    req = urllib.request.Request(BASE + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except OSError as e:
        return 0, str(e).encode()

def embed(path):
    with urllib.request.urlopen(EMBED + path, timeout=10) as r:
        return json.loads(r.read())

def gauges():
    out = {}
    try:
        with urllib.request.urlopen(METRICS + "/metrics", timeout=2) as r:
            for line in r.read().decode().splitlines():
                if line.startswith(("vellev_unflushed_bytes", "vellev_flush_build", "vellev_writes_held")):
                    name, value = line.rsplit(" ", 1)
                    name = name.split("{")[0]
                    out[name] = out.get(name, 0) + float(value)
    except OSError:
        pass
    return out

def cgroup(name):
    got = subprocess.run(["docker", "exec", CONTAINER, "cat", "/sys/fs/cgroup/" + name], capture_output=True, text=True)
    return got.stdout

peak_anon = 0
# memory.stat as it stood when the container's own count was highest.
highest, at_highest = 0, {}
done = threading.Event()
def sample():
    global peak_anon, highest, at_highest
    while not done.is_set():
        current = cgroup("memory.current").strip()
        stat = dict(line.split() for line in cgroup("memory.stat").splitlines() if len(line.split()) == 2)
        if current.isdigit() and int(current) > highest:
            highest = int(current)
            at_highest = {k: int(stat.get(k, 0)) >> 20 for k in ("anon", "file", "file_dirty", "file_writeback", "file_mapped", "shmem", "kernel", "inactive_file", "active_file", "slab_reclaimable")}
        for line in cgroup("memory.stat").splitlines():
            parts = line.split()
            if len(parts) == 2 and parts[0] == "anon":
                peak_anon = max(peak_anon, int(parts[1]))
        done.wait(0.1)

def text(length):
    words = []
    while sum(len(w) + 1 for w in words) < length:
        words.append(rng.choice(WORDS))
    return " ".join(words)[:length]

def changes(rows):
    return ('{"changes":[' + ",".join(rows) + ']}').encode()

def row(n, properties):
    return '{"op":"upsert","collection":"docs","id":"%s","properties":%s}' % (uuid.UUID(int=n + 1), properties)

def tenant(name, embedding):
    status, body = call("PUT", f"/v1/tenants/{name}")
    assert status < 300, (status, body)
    schema = {"name": "docs", "properties": [{"name": "body", "data_type": "text", "searchable": True}],
              "embedding": embedding}
    status, body = call("PUT", f"/v1/tenants/{name}/collections/docs", json.dumps(schema).encode())
    assert status < 300, (status, body)

vector = base64.b64encode(struct.pack("<768f", *(rng.uniform(-1, 1) for _ in range(768)))).decode()
POOL = [json.dumps({"body": text(700)}) + ',"vector":"' + vector + '"' for _ in range(500)]
fills = []
for c in range(CHUNKS):
    tenant(f"fill{c}", {"provider": "none", "model": "client", "dimensions": 768})
    fills.append(changes(row(n, POOL[n % 500]) for n in range(4000)))
tenant("big", {"provider": "http", "url": "http://embed:8000", "model": "fake", "dimensions": 1536, "properties": ["body"]})
large = [json.dumps({"body": text(940)}) for _ in range(500)]

threading.Thread(target=sample, daemon=True).start()
time.sleep(5)
baseline = peak_anon
count = 30500
while True:
    body = changes(row(n, large[n % 500]) for n in range(count))
    embed("/hold")
    result = []
    big = threading.Thread(target=lambda: result.append(call("POST", "/v1/tenants/big/changes", body)), daemon=True)
    big.start()
    while big.is_alive() and embed("/state")["waiting"] == 0:
        time.sleep(0.05)
    if big.is_alive():
        break
    status, said = result[0]
    print(f"{count} rows, {len(body)} bytes: {status} {said[:200]!r}", flush=True)
    assert status == 413 and count > 20000, f"the large write ended {status} without asking for a vector"
    count -= 500
print(f"large write: {count} rows, {len(body) / 2**20:.1f} MiB body, waiting for its vectors", flush=True)

answers = [None] * CHUNKS
def fill(c):
    answers[c] = call("POST", f"/v1/tenants/fill{c}/changes", fills[c])[0]
threads = [threading.Thread(target=fill, args=(c,), daemon=True) for c in range(CHUNKS)]
for th in threads: th.start()
for th in threads: th.join()
at = gauges()
embed("/release")
big.join()
status, said = result[0]
time.sleep(30)
done.set()
print(f"WORST at_highest chunks={CHUNKS} current={highest >> 20}MiB stat={at_highest} events={cgroup('memory.events').split()}")
print(f"fill writes answered {answers}")
print(f"at release: {({k: int(v) for k, v in at.items()})}")
print(f"large write answered {status} {said[:200] if status != 200 else b''!r}")
def peak():
    got = cgroup("memory.peak").strip()
    return int(got) >> 20 if got.isdigit() else -1

running = subprocess.run(["docker", "inspect", "-f", "oomkilled={{.State.OOMKilled}} running={{.State.Running}}", CONTAINER], capture_output=True, text=True).stdout.strip()
print(f"WORST chunks={CHUNKS} rows={count} status={status} anon_before={baseline >> 20}MiB peak_anon={peak_anon >> 20}MiB "
      f"memory_peak={peak()}MiB {running} after={ {k: int(v) for k, v in gauges().items()} }")
