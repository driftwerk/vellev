"""The cost of handing freed pages back at once: the same load on a fresh node
with and without it, on one machine, the order turned about each time.
speed.py IMAGE REPEATS"""
import base64, json, os, random, statistics, struct, subprocess, sys, time, urllib.error, urllib.request, uuid

IMAGE, REPEATS = sys.argv[1], int(sys.argv[2])
TAG = IMAGE.split(":")[-1]
BASE = "http://127.0.0.1:58152"
SETTING = "dirty_decay_ms:0,muzzy_decay_ms:0"
WORDS = [f"w{n}" for n in range(3000)]

def sh(*args, check=True):
    return subprocess.run(args, capture_output=True, text=True, check=check).stdout

def call(method, path, body=None):
    headers = {"authorization": "Bearer dev-key", "content-type": "application/json", "x-vellev-request": str(uuid.uuid4())}
    req = urllib.request.Request(BASE + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=600) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except OSError as e:
        return 0, str(e).encode()

def cpu():
    said = sh("docker", "exec", "node", "cat", "/sys/fs/cgroup/cpu.stat")
    return int(said.split("usage_usec ")[1].split()[0]) / 1e6

def vector(rng):
    return base64.b64encode(struct.pack("<768f", *(rng.uniform(-1, 1) for _ in range(768)))).decode()

def words(rng, n):
    return " ".join(rng.choice(WORDS) for _ in range(n))

def load():
    """The same rows, writes and questions every time: (name, seconds) lists."""
    rng = random.Random(7)
    vectors = [vector(rng) for _ in range(500)]
    texts = [words(rng, 150) for _ in range(500)]
    next_id = 0
    def changes(count):
        nonlocal next_id
        out = ",".join('{"op":"upsert","collection":"docs","id":"%s","properties":{"body":"%s"},"vector":"%s"}'
                       % (uuid.UUID(int=n + 1), texts[n % 500], vectors[n % 500]) for n in range(next_id, next_id + count))
        next_id += count
        return ('{"changes":[' + out + "]}").encode()
    status, said = call("PUT", "/v1/tenants/t")
    assert status < 300, (status, said)
    schema = {"name": "docs", "properties": [{"name": "body", "data_type": "text", "searchable": True}],
              "embedding": {"provider": "none", "model": "client", "dimensions": 768}}
    status, said = call("PUT", "/v1/tenants/t/collections/docs", json.dumps(schema).encode())
    assert status < 300, (status, said)
    figures, turned_away = {}, 0
    def sent(path, body):
        nonlocal turned_away
        while True:
            began = time.time()
            status, said = call("POST", path, body)
            if status == 200:
                return time.time() - began
            assert status in (429, 503), (status, said[:200])
            turned_away += 1
            time.sleep(1)
    def phase(name, path, bodies, rows=0):
        bodies = list(bodies)
        started, used = time.time(), cpu()
        took = sorted(sent(path, b) for b in bodies)
        wall = time.time() - started
        figures[f"{name} p50 ms"] = statistics.median(took) * 1000
        figures[f"{name} p95 ms"] = took[int(len(took) * 0.95)] * 1000
        figures[f"{name} cpu s"] = cpu() - used
        if rows:
            figures[f"{name} rows/s"] = rows / wall
    phase("bulk write (2000 rows)", "/v1/tenants/t/changes", (changes(2000) for _ in range(40)), 80000)
    phase("small write (16 rows)", "/v1/tenants/t/changes", (changes(16) for _ in range(500)), 8000)
    time.sleep(30)
    path = "/v1/tenants/t/collections/docs/"
    asked = [(words(rng, 3), vectors[rng.randrange(500)]) for _ in range(600)]
    phase("nearest search", path + "nearest", (json.dumps({"vector": v, "limit": 10}).encode() for _, v in asked))
    phase("keyword search", path + "keyword", (json.dumps({"text": t, "limit": 10}).encode() for t, _ in asked))
    phase("hybrid search", path + "hybrid", (json.dumps({"text": t, "vector": v, "limit": 10}).encode() for t, v in asked))
    figures["writes turned away"] = turned_away
    return figures

def run(arm, n):
    sh("docker", "rm", "-f", "node", check=False)
    sh("docker", "volume", "rm", "data", check=False)
    sh("docker", "volume", "create", "data")
    sh("docker", "run", "--rm", "-u", "0", "-v", "data:/data", "--entrypoint", "chown", IMAGE, "10001:10001", "/data")
    sh("docker", "exec", "pg", "psql", "-q", "-U", "vellev", "-d", "postgres", "-c", f"create database s{n}_{arm}_{TAG}")
    subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", shell=True, check=True)
    sh("docker", "run", "-d", "--name", "node", "--network", "prove", "--memory=2g", "--memory-swap=2g", "--cpus=3",
       "-p", "127.0.0.1:58152:8080", "-v", "data:/data",
       "-e", f"_RJEM_MALLOC_CONF={SETTING if arm == 'setting' else ''}",
       "-e", f"VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/s{n}_{arm}_{TAG}", "-e", "VELLEV_STORE=file:///data/store",
       "-e", "VELLEV_CACHE_DIR=/data/cache", "-e", "VELLEV_API_KEYS=dev-key", "-e", "VELLEV_MEMORY_MB=512", IMAGE)
    for _ in range(600):
        if call("GET", "/health/ready")[0] == 200:
            break
        time.sleep(0.5)
    figures = load()
    figures["peak memory with page cache MiB"] = int(sh("docker", "exec", "node", "cat", "/sys/fs/cgroup/memory.peak")) >> 20
    return figures

results = {"plain": [], "setting": []}
for n in range(REPEATS):
    for arm in (("plain", "setting") if n % 2 == 0 else ("setting", "plain")):
        figures = run(arm, n)
        results[arm].append(figures)
        print("RUN", n, arm, json.dumps({k: round(v, 2) for k, v in figures.items()}), flush=True)
print(f"SPEED {IMAGE}: {REPEATS} repeats; middle (lowest-highest); change is the middle of the same-repeat ratios")
for name in results["plain"][0]:
    said = []
    for arm in ("plain", "setting"):
        v = [r[name] for r in results[arm]]
        said.append(f"{arm} {statistics.median(v):.1f} ({min(v):.1f}-{max(v):.1f})")
    ratios = [s[name] / p[name] for p, s in zip(results["plain"], results["setting"]) if p[name]]
    change = f"{(statistics.median(ratios) - 1) * 100:+.0f}% ({(min(ratios) - 1) * 100:+.0f} to {(max(ratios) - 1) * 100:+.0f})" if ratios else "-"
    print(f"SPEED {name}: {said[0]} | {said[1]} | {change}")
