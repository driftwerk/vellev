"""DW-1160: services, one node and its API. Made-up data only."""
import http.client, json, os, random, subprocess, time, uuid

OLD = "kingsleyh/vellev:sha-fbc81520f9303b70554a08fcb0bfc63619734110@sha256:0b1b176477170b52bc2c0407fe2cca62b81f8a11fd745a4d44305d5ae1564571"
NEW = "kingsleyh/vellev:sha-3fdd13b630d49091b7ad1e4bc0e8bc38c9ac0eca@sha256:c85e41b8c9a3c38bc32ec68e63da84bd55d93af6e2444667a0a4ea655f9c25ee"
IMAGES = {"old": OLD, "new": NEW}
KEY = "made-up-key"
S3 = "adobe/s3mock@sha256:ab01a6946750f451ca215a47e91030695b260e4003b8a5a6201d25029b8fca92"
OUT_DIR = os.environ.get("OUT_DIR", "results")
MODELS = "dw1160-models"
MIB = 1 << 20
LIMIT_MIB = 2048


class NoResult(Exception):
    """The run stopped early: neither a pass nor a fail."""


# Settings Postgres is started with, where a run wants to read its log.
PG_ARGS = []


class Now:
    """The names of the run's containers, and its log."""
    out = node = pg = store = net = cache = sampler = None
    count = 0
    plant = None


def say(*words):
    line = time.strftime("%H:%M:%S ", time.gmtime()) + " ".join(str(w) for w in words)
    print(line, flush=True)
    if Now.out:
        with open(Now.out, "a") as f:
            f.write(line + "\n")


def sh(*args, check=True):
    done = subprocess.run(args, capture_output=True, text=True)
    if check and done.returncode:
        raise NoResult(f"{' '.join(args)}\n{done.stdout}{done.stderr}")
    return done.stdout.strip()


def services():
    """A fresh Postgres, store, network and cache volume."""
    Now.count += 1
    name = f"dw1160-{os.getpid()}-{Now.count}"
    Now.node, Now.pg, Now.store, Now.net, Now.cache = (f"{name}-{x}" for x in ("node", "pg", "s3", "net", "cache"))
    sh("docker", "network", "create", Now.net)
    sh("docker", "run", "-d", "--name", Now.pg, "--network", Now.net, "-e", "POSTGRES_USER=vellev",
       "-e", "POSTGRES_PASSWORD=vellev", "-e", "POSTGRES_DB=vellev", "postgres:17",
       *[x for a in PG_ARGS for x in ("-c", a)])
    sh("docker", "run", "-d", "--name", Now.store, "--network", Now.net, "-e",
       "COM_ADOBE_TESTING_S3MOCK_STORE_INITIAL_BUCKETS=vellev-data,vellev-backups", S3)
    for _ in range(90):
        ready = [["docker", "exec", Now.pg, "pg_isready", "-h", "127.0.0.1", "-U", "vellev"],
                 ["docker", "exec", Now.store, "wget", "-q", "-O", "/dev/null", "http://127.0.0.1:9090/vellev-data"]]
        if all(subprocess.run(c, capture_output=True).returncode == 0 for c in ready):
            return
        time.sleep(1)
    raise NoResult("postgres or the store didn't start")


def left_behind():
    """A node that was never stopped, because it died or the run broke off: how it ended and the
    memory samples, saved whatever happens next."""
    sampler, Now.sampler = Now.sampler, None
    if sampler:
        sampler.done.set()
        sampler.join(10)
        with open(Now.out.replace(".txt", f".{Now.count}.samples"), "w") as f:
            f.write("time unreclaimable_mib anon_mib\n")
            f.writelines(f"{t:.1f} {u:.0f} {a:.0f}\n" for t, u, a in sampler.samples)
    found = subprocess.run(["docker", "inspect", "-f", "{{json .State}}", Now.node], capture_output=True, text=True)
    if found.returncode:
        return
    state = json.loads(found.stdout)
    kernel = subprocess.run(["sudo", "-n", "dmesg"], capture_output=True, text=True).stdout.splitlines()
    record = {"running": state["Running"], "exit_code": state["ExitCode"], "oom_killed": state["OOMKilled"],
              "memory_events": sampler.events if sampler else None,
              "samples": len(sampler.samples) if sampler else 0,
              "last_samples_unreclaimable_mib": [round(u) for _, u, _ in sampler.samples[-20:]] if sampler else [],
              "highest_unreclaimable_mib": round(max((u for _, u, _ in sampler.samples), default=0)) if sampler else None,
              "kernel_log": [l for l in kernel if "oom" in l.lower() or "Killed process" in l][-8:]}
    with open(Now.out.replace(".txt", f".{Now.count}.left.json"), "w") as f:
        json.dump(record, f, indent=1)
    say(f"NODE LEFT: running={record['running']} exit={record['exit_code']} oom_killed={record['oom_killed']} "
        f"samples={record['samples']}", json.dumps(record))


def clean():
    if not Now.node:
        return
    if Now.out:
        left_behind()
    # A run that failed part way keeps its node's log.
    log = subprocess.run(["docker", "logs", Now.node], capture_output=True, text=True)
    if log.returncode == 0 and Now.out:
        with open(Now.out.replace(".txt", ".node.log"), "a") as f:
            f.write(f"\n===== node left by a run that stopped =====\n{log.stdout}{log.stderr}")
    if PG_ARGS and Now.out:
        # A statement known to be slow: the log that is read must show it.
        sh("docker", "exec", Now.pg, "psql", "-U", "vellev", "-c", "select pg_sleep(0.6)", check=False)
        log = subprocess.run(["docker", "logs", Now.pg], capture_output=True, text=True)
        with open(Now.out.replace(".txt", f".pg{Now.count}.log"), "w") as f:
            f.write(log.stdout + log.stderr)
    for name in (Now.node, Now.pg, Now.store):
        sh("docker", "rm", "-fv", name, check=False)
    sh("docker", "volume", "rm", Now.cache, check=False)
    sh("docker", "network", "rm", Now.net, check=False)


def ask(port, method, path, body=None, raw=False, tries=60, timeout=180):
    data = body if isinstance(body, (bytes, type(None))) else json.dumps(body).encode()
    last = "no answer"
    for _ in range(tries):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
        try:
            conn.request(method, path, data, {"authorization": f"Bearer {KEY}", "content-type": "application/json"})
            answer = conn.getresponse()
            text = answer.read()
        except (OSError, http.client.HTTPException) as error:
            if raw:
                raise
            last = repr(error)
            time.sleep(1)
            continue
        finally:
            conn.close()
        if raw:
            return answer.status, text
        if answer.status in (429, 502, 503, 504):
            last = f"{answer.status} {text[:200]!r}"
            time.sleep(min(float(answer.headers.get("retry-after") or 1), 5))
            continue
        if answer.status >= 400:
            raise RuntimeError(f"{method} {path}: {answer.status} {text[:400]!r}")
        return json.loads(text) if text else None
    raise RuntimeError(f"{method} {path}: {last} after {tries} tries")


def oid(n):
    return str(uuid.UUID(int=n + 1))


def vector(seed, dims=768):
    r = random.Random(seed)
    return [round(r.uniform(-1, 1), 4) for _ in range(dims)]


WORDS = "amber basil cedar dune ember fjord grove heron iris juniper kelp lotus maple north ochre pine quartz reed slate tidal umber violet willow yarrow zinc".split()


def words(seed, n=12):
    r = random.Random(seed)
    return " ".join(r.choice(WORDS) for _ in range(n))


def collection(port, tenant, name, local=False):
    ask(port, "PUT", f"/v1/tenants/{tenant}")
    embedding = ({"provider": "local", "model": "BAAI/bge-base-en-v1.5", "dimensions": 768, "properties": ["text"]}
                 if local else {"provider": "none", "model": "client", "dimensions": 768})
    ask(port, "PUT", f"/v1/tenants/{tenant}/collections/{name}", {
        "name": name, "embedding": embedding,
        "properties": [{"name": "text", "data_type": "text", "searchable": True}]})
