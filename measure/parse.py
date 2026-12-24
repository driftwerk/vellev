"""What one request costs while it is read and parsed: the most allocated, over what it was before."""
import base64, json, random, re, struct, subprocess, sys, time, uuid, urllib.request, urllib.error

kind, where = sys.argv[1], sys.argv[2]
rng = random.Random(1)
words = [f"w{i}" for i in range(20000)]
def text(length):
    out, size = [], 0
    while size < length:
        out.append(rng.choice(words)); size += len(out[-1]) + 1
    return " ".join(out)[:length]
def call(method, path, body):
    req = urllib.request.Request("http://127.0.0.1:58152" + path, data=body, method=method, headers={
        "authorization": "Bearer dev-key", "content-type": "application/json", "x-vellev-request": str(uuid.uuid4())})
    try:
        with urllib.request.urlopen(req, timeout=600) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
def lines():
    got = subprocess.run(["docker", "logs", "node"], capture_output=True, text=True).stderr
    return [tuple(float(x) for x in m) for m in re.findall(r"^JE t=([\d.]+) allocated=(\d+) peak=(\d+)", got, re.M)]

vector = base64.b64encode(struct.pack("<768f", *(rng.uniform(-1, 1) for _ in range(768)))).decode()
embedding = ({"provider": "http", "url": "http://embed:8000", "model": "fake", "dimensions": 1536, "properties": ["body"]}
             if kind == "made" else {"provider": "none", "model": "client", "dimensions": 768})
rows, length = {"supplied": (6500, 700), "made": (30500, 940), "longtext": (30, 1_000_000), "deletes": (260000, 0)}[kind]
pool = [json.dumps({"body": text(length)}) + ('' if kind == "made" else ',"vector":"' + vector + '"') for _ in range(min(rows, 200))]
def one(i, collection):
    ident = str(uuid.UUID(int=i + 1))
    if kind == "deletes":
        return '{"op":"delete","collection":"%s","id":"%s"}' % (collection, ident)
    return '{"op":"upsert","collection":"%s","id":"%s","properties":%s}' % (collection, ident, pool[i % len(pool)])

assert call("PUT", "/v1/tenants/t0", None) < 300
schema = {"name": "docs", "properties": [{"name": "body", "data_type": "text", "searchable": True}], "embedding": embedding}
assert call("PUT", "/v1/tenants/t0/collections/docs", json.dumps(schema).encode()) < 300
for collection in ([where] if where != "both" else []):
    body = ('{"changes":[' + ",".join(one(i, collection) for i in range(rows)) + ']}').encode()
    time.sleep(8)
    before = lines()[-1][1]
    began = time.time()
    status = call("POST", "/v1/tenants/t0/changes", body)
    took = time.time() - began
    time.sleep(8)
    during = [l for l in lines() if l[0] >= began]
    peak, after = max(l[2] for l in during), during[-1][1]
    print(f"PARSE kind={kind} collection={collection} status={status} body={len(body) / 2**20:.1f}MiB took={took:.1f}s "
          f"before={before / 2**20:.0f} peak={peak / 2**20:.0f} after={after / 2**20:.0f} "
          f"K_peak={(peak - before) / len(body):.1f} K_kept={(after - before) / len(body):.2f}", flush=True)
