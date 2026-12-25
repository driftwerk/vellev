"""An ordinary light restart: a checkpoint that lists 200 small logs to replay,
opened by each image in turn, the order turned about each time.
restart.py REPEATS NAME=IMAGE..."""
import base64, json, random, statistics, struct, subprocess, sys, time, urllib.error, urllib.request, uuid

REPEATS = int(sys.argv[1])
IMAGES = dict(a.split("=", 1) for a in sys.argv[2:])
BASE, PROXY = "http://127.0.0.1:58152", "http://127.0.0.1:58154"

def sh(*args, check=True):
    got = subprocess.run(args, capture_output=True, text=True)
    if check and got.returncode:
        sys.exit(f"{args}: {got.stderr}")
    return got.stdout

def call(base, method, path, body=None):
    headers = {"authorization": "Bearer dev-key", "content-type": "application/json", "x-vellev-request": str(uuid.uuid4())}
    req = urllib.request.Request(base + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except OSError as e:
        return 0, str(e).encode()

rng = random.Random(7)
VECTOR = base64.b64encode(struct.pack("<128f", *(rng.uniform(-1, 1) for _ in range(128)))).decode()
next_id = 0

def rows(count):
    global next_id
    out = ",".join('{"op":"upsert","collection":"docs","id":"%s","properties":{"body":"a row to replay"},"vector":"%s"}'
                   % (uuid.UUID(int=n + 1), VECTOR) for n in range(next_id, next_id + count))
    next_id += count
    return ('{"changes":[' + out + "]}").encode()

def start(image):
    sh("docker", "rm", "-f", "node", check=False)
    sh("docker", "run", "-d", "--name", "node", "--network", "prove", "--memory=2g", "--memory-swap=2g", "--cpus=3",
       "-p", "127.0.0.1:58152:8080", "-p", "127.0.0.1:58153:9464",
       "-e", "VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/light", "-e", "VELLEV_STORE=s3://vellev",
       "-e", "AWS_ENDPOINT=http://slow:8000", "-e", "AWS_ACCESS_KEY_ID=x", "-e", "AWS_SECRET_ACCESS_KEY=x",
       "-e", "AWS_REGION=us-east-1", "-e", "AWS_ALLOW_HTTP=true", "-e", "VELLEV_CACHE_DIR=/tmp/cache",
       "-e", "VELLEV_API_KEYS=dev-key", "-e", "VELLEV_MEMORY_MB=512", "-e", "VELLEV_FLUSH_ROWS=5000",
       "-e", "VELLEV_METRICS_LISTEN=0.0.0.0:9464", image)
    for _ in range(600):
        if call(BASE, "GET", "/health/ready")[0] == 200:
            return
        time.sleep(0.2)
    sys.exit("never ready: " + sh("docker", "logs", "--tail", "30", "node"))

def gauge(name):
    said = call("http://127.0.0.1:58153", "GET", "/metrics")[1].decode()
    return sum(float(l.rsplit(" ", 1)[1]) for l in said.splitlines() if l.split("{")[0].split(" ")[0] == name)

def ok(answer):
    if answer[0] >= 300:
        sys.exit(f"refused: {answer}")

start(IMAGES["main"])
ok(call(BASE, "PUT", "/v1/tenants/t"))
ok(call(BASE, "PUT", "/v1/tenants/t/collections/docs", json.dumps({"name": "docs", "properties": [{"name": "body", "data_type": "text", "searchable": True}], "embedding": {"provider": "none", "model": "client", "dimensions": 128}}).encode()))
call(PROXY, "GET", "/__hold")
ok(call(BASE, "POST", "/v1/tenants/t/changes", rows(5000)))
time.sleep(5)
for _ in range(200):
    ok(call(BASE, "POST", "/v1/tenants/t/changes", rows(1)))
call(PROXY, "GET", "/__release")
for _ in range(300):
    if gauge("vellev_unflushed_rows") == 200:
        break
    time.sleep(0.2)
left = gauge("vellev_unflushed_rows")
if left != 200:
    sys.exit(f"the checkpoint did not leave 200 rows to replay: {left} unflushed")
print("PREPARED: a checkpoint of 5000 rows that lists 200 logs to replay", flush=True)
sh("docker", "kill", "node")
time.sleep(35)

took = {name: [] for name in IMAGES}
names = list(IMAGES)
for n in range(REPEATS):
    order = names[n % len(names):] + names[:n % len(names)]
    for name in order:
        start(IMAGES[name])
        call(PROXY, "GET", "/__logs")
        began = time.time()
        ok(call(BASE, "POST", "/v1/tenants/t/changes", rows(1)))
        seconds = time.time() - began
        read = call(PROXY, "GET", "/__logs")[1].decode()
        held = int(gauge("vellev_unflushed_rows"))
        took[name].append(seconds)
        print(f"RUN {n} {name}: first write answered after {seconds * 1000:.0f} ms, {read} logs read, {held} rows unflushed", flush=True)
        sh("docker", "kill", "node")
        time.sleep(35)
for name, v in took.items():
    print(f"LIGHT {name}: first write after a restart, {REPEATS} repeats: middle {statistics.median(v) * 1000:.0f} ms ({min(v) * 1000:.0f}-{max(v) * 1000:.0f})", flush=True)
