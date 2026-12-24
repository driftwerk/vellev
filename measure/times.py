"""How long ordinary writes take, one at a time on one connection: times.py LABEL ROUND."""
import base64, http.client, json, random, struct, sys, time, uuid

label, round_ = sys.argv[1], sys.argv[2]
rng = random.Random(1)
words = [f"w{i}" for i in range(20000)]
def text(length):
    out, size = [], 0
    while size < length:
        out.append(rng.choice(words)); size += len(out[-1]) + 1
    return " ".join(out)[:length]

link = http.client.HTTPConnection("127.0.0.1", 58152, timeout=120)
def call(method, path, body):
    link.request(method, path, body, {"authorization": "Bearer dev-key", "content-type": "application/json",
                                      "x-vellev-request": str(uuid.uuid4())})
    response = link.getresponse()
    said = response.read()
    assert response.status < 300, (response.status, said[:300])

def schema(name, embedding):
    call("PUT", f"/v1/tenants/t0/collections/{name}", json.dumps(
        {"name": name, "properties": [{"name": "body", "data_type": "text", "searchable": True}], "embedding": embedding}))

call("PUT", "/v1/tenants/t0", None)
schema("supplied", {"provider": "none", "model": "client", "dimensions": 768})
schema("made", {"provider": "http", "url": "http://embed:8000", "model": "fake", "dimensions": 1536, "properties": ["body"]})
vector = base64.b64encode(struct.pack("<768f", *(rng.uniform(-1, 1) for _ in range(768)))).decode()
short = json.dumps({"body": text(700)})
long_ = json.dumps({"body": text(940)})

def batch(changes):
    return ('{"changes":[' + ",".join(changes) + ']}').encode()
def upsert(collection, n):
    rest = f',"vector":"{vector}"' if collection == "supplied" else ""
    properties = short if collection == "supplied" else long_
    return '{"op":"upsert","collection":"%s","id":"%s","properties":%s%s}' % (collection, uuid.UUID(int=n), properties, rest)
def delete(n):
    return '{"op":"delete","collection":"supplied","id":"%s"}' % uuid.UUID(int=n)

def timed(shape, bodies):
    took = []
    for body in bodies:
        began = time.perf_counter()
        call("POST", "/v1/tenants/t0/changes", body)
        took.append((time.perf_counter() - began) * 1000)
    took.sort()
    print(f"TIME image={label} round={round_} shape={shape} n={len(took)} body={len(bodies[0])} "
          f"p50={took[len(took) // 2]:.2f} p99={took[len(took) * 99 // 100]:.2f} mean={sum(took) / len(took):.2f}", flush=True)

timed("one-supplied", [batch([upsert("supplied", 1_000_000 + i)]) for i in range(1000)])
timed("hundred-supplied", [batch([upsert("supplied", 1 + i * 100 + j) for j in range(100)]) for i in range(100)])
timed("hundred-made", [batch([upsert("made", 2_000_000 + i * 100 + j) for j in range(100)]) for i in range(60)])
timed("hundred-deletes", [batch([delete(1 + i * 100 + j) for j in range(100)]) for i in range(100)])
