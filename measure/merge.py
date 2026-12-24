"""What a merge of one tenant's segments takes and gives back (DW-1052).

merge.py BASE METRICS CONTAINER
The node holds the burst's data, in a container with room to merge, rounds every 60 s.
"""
import json, subprocess, sys, threading, time, urllib.request, uuid

BASE, METRICS, CONTAINER = sys.argv[1:4]
DIMS = 768

def call(method, path, body=None, timeout=600):
    headers = {"authorization": "Bearer dev-key", "content-type": "application/json",
               "x-vellev-request": str(uuid.uuid4())}
    req = urllib.request.Request(BASE + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()

samples = []
began = time.time()
done = threading.Event()

def sample():
    while not done.is_set():
        row = {"t": round(time.time() - began, 2), "segments": 0, "merges": 0}
        with urllib.request.urlopen(METRICS + "/metrics", timeout=10) as r:
            for line in r.read().decode().splitlines():
                if line.startswith("#"):
                    continue
                name, value = line.rsplit(" ", 1)
                if name == "vellev_allocator_allocated_bytes":
                    row["allocated"] = float(value) / 2**20
                elif name.startswith("vellev_segments{"):
                    row["segments"] += int(float(value))
                elif name == 'vellev_merges_ended_total{outcome="committed"}':
                    row["merges"] = int(float(value))
        got = subprocess.run(["docker", "exec", CONTAINER, "cat", "/sys/fs/cgroup/memory.stat"], capture_output=True, text=True)
        row["anon"] = next(int(l.split()[1]) for l in got.stdout.splitlines() if l.startswith("anon ")) / 2**20
        samples.append(row)
        done.wait(0.1)

def write(tenant):
    vector = [0.5] * DIMS
    change = {"op": "upsert", "collection": "docs", "id": f"{tenant:08x}-0000-4000-8000-{10**9:012x}",
              "properties": {"body": "one more"}, "vector": vector}
    for _ in range(120):
        status, body = call("POST", f"/v1/tenants/t{tenant}/changes", json.dumps({"changes": [change]}).encode())
        if status == 200:
            return
        print("write", tenant, status, body[:200], flush=True)
        time.sleep(1)
    raise SystemExit("the tenant took no write")

def say(what, x):
    print(f"{what}: anon {x['anon']:.0f}MiB allocated {x['allocated']:.0f}MiB segments {x['segments']} merges {x['merges']}", flush=True)

# The model is loaded, as it was in the burst.
s, b = call("POST", "/v1/tenants/emb/changes", json.dumps({"changes": [
    {"op": "upsert", "collection": "docs", "id": "00000009-0000-4000-8000-ffffffffffff", "properties": {"body": "one more"}}]}).encode())
assert s == 200, (s, b[:300])
sampler = threading.Thread(target=sample)
sampler.start()
time.sleep(20)
say("MERGE start, model loaded", samples[-1])
for tenant in (1, 2, 3):
    opened = time.time() - began
    say(f"MERGE t{tenant} before load", samples[-1])
    write(tenant)
    time.sleep(45)
    before = samples[-1]
    say(f"MERGE t{tenant} loaded, before its merges", before)
    # The first round comes 60 s after the tenant is opened.
    time.sleep(120)
    after = samples[-1]
    during = [x for x in samples if x["t"] > before["t"]]
    say(f"MERGE t{tenant} after", after)
    print(f"MERGE t{tenant} RESULT merges {after['merges'] - before['merges']} segments {before['segments']} -> {after['segments']}; "
          f"anon before {before['anon']:.0f} peak {max(x['anon'] for x in during):.0f} after {after['anon']:.0f}; "
          f"allocated before {before['allocated']:.0f} peak {max(x['allocated'] for x in during):.0f} after {after['allocated']:.0f}", flush=True)
done.set()
sampler.join()
json.dump(samples, open(sys.argv[0].rsplit("/", 1)[0] + "/merge.json", "w"))
