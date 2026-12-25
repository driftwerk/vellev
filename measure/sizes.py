"""DW-1214 scratch: stored bytes against the bytes a read copy takes, for text
and for vectors apart.

sizes.py NAME=SHA   (image tagged vellev:NAME)

For each kind: published rows, then two backlogs of unflushed rows. At each of
the three the stored bytes are summed, and a node that writes nothing opens a
copy with one read, whose resident bytes it reports.
"""
import json, sys, time, uuid

import restart
from restart import assert_ok, call, create, gauge, inside, ready, sh, sql

restart.FILLER = "vellev:" + sys.argv[1].split("=")[0]
SHA = sys.argv[1].split("=")[1]
PUBLISHED_WRITES = 4
# kind: rows a write, writes in the first backlog (the second has twice as many),
# characters of text a row.
KINDS = {"text": (15250, 4, 940), "vectors": (15250, 1, 12)}


def words(n, length):
    """Text of `length` characters that no other row has."""
    rng = restart.random.Random(n)
    said = f"{n} "
    while len(said) < length:
        said += rng.choice(restart.WORDS) + " "
    return said[:length]


def changes(first, count, length):
    return json.dumps({"changes": [
        {"op": "upsert", "collection": "docs", "id": str(uuid.UUID(int=n + 1)), "properties": {"body": words(n, length)}}
        for n in range(first, first + count)]}).encode()


def stored():
    """Bytes and files under the store, by the directory each file is in."""
    said = inside("find /data/store -type f -printf '%h %s\\n'")
    got = {}
    for line in said.splitlines():
        path, size = line.rsplit(" ", 1)
        kind = path.rsplit("/", 1)[1]
        total, files = got.get(kind, (0, 0))
        got[kind] = (total + int(size), files + 1)
    return got


def node(*env):
    create(restart.FILLER, 4, "base", *env)
    sh("docker", "start", "node")
    assert ready(), sh("docker", "logs", "--tail", "40", "node")


def write(next_at, writes, rows, length):
    taken, refused = 0, 0
    while taken < writes:
        status, said = call("POST", "/v1/tenants/t0/changes", changes(next_at, rows, length))
        if status == 200:
            taken, next_at, refused = taken + 1, next_at + rows, 0
        else:
            refused += 1
            print(f"refused: {status} {said[:200]}", flush=True)
            assert refused < 10, "STATE NOT MADE"
        time.sleep(8 if status == 200 else 3)
    return next_at


def copy_resident():
    """Open a copy on a node that writes nothing, and what it says it takes."""
    inside("rm -f /data/cache/warm-tenants.json")
    node("VELLEV_MEMORY_MB=3072")
    status, said = call("POST", "/v1/tenants/t0/collections/docs/list", b'{"limit":1}', 300)
    assert_ok(status, said)
    # The gauge is of the last sweep: wait until it says the same twice.
    before, until = 0, time.time() + 180
    while time.time() < until:
        time.sleep(20)
        call("POST", "/v1/tenants/t0/collections/docs/list", b'{"limit":1}', 300)
        now = int(gauge("vellev_tenants_resident_bytes"))
        if now and now == before:
            break
        before = now
    assert now, "no resident figure"
    assert gauge("vellev_tenant_opens_total", 'kind="writer"') == 0, "the reading node opened a writer"
    sh("docker", "kill", "node")
    return now


def report(kind, stage, rows):
    files = stored()
    resident = copy_resident()
    print(f"SIZES kind={kind} stage={stage} commit={SHA} rows={rows} copy_resident={resident} "
          + " ".join(f"{name}_bytes={b} {name}_files={n}" for name, (b, n) in sorted(files.items())), flush=True)


def one(kind, rows, tail, length):
    sh("docker", "rm", "-f", "node", check=False)
    for volume in ("data", "models"):
        sh("docker", "volume", "rm", "-f", volume)
        sh("docker", "volume", "create", volume)
    sh("docker", "run", "--rm", "-u", "0", "-v", "data:/data", "-v", "models:/models",
       "--entrypoint", "chown", restart.FILLER, "10001:10001", "/data", "/models")
    sql("drop database if exists base with (force)")
    sql("create database base")
    node()
    assert_ok(*call("PUT", "/v1/tenants/t0"))
    schema = {"name": "docs", "properties": [{"name": "body", "data_type": "text", "searchable": True}]}
    # The API asks for an embedding in every schema. With no provider the client
    # brings the vectors, and these writes bring none, so "text" holds no vector.
    schema["embedding"] = {"provider": "none", "model": "client", "dimensions": 1}
    if kind == "vectors":
        schema["properties"][0]["searchable"] = False
        schema["embedding"] = {"provider": "http", "url": "http://embed:8000", "model": "fake",
                               "dimensions": 1536, "properties": ["body"]}
    assert_ok(*call("PUT", "/v1/tenants/t0/collections/docs", json.dumps(schema).encode()))
    next_at = write(0, PUBLISHED_WRITES, rows, length)
    time.sleep(30)
    sh("docker", "stop", "-t", "60", "node")
    report(kind, "published", next_at)
    inside("find /data/store -type d -name segment -exec chmod 555 {} +")
    for stage in ("backlog1", "backlog2"):
        # Past the lease the writer before held as it was killed.
        time.sleep(35)
        node(f"VELLEV_UNFLUSHED_MB={restart.FILL_BOUND_MIB}")
        next_at = write(next_at, tail, rows, length)
        print(f"{kind} {stage}: unflushed gauge {int(gauge('vellev_unflushed_bytes')) >> 20} MiB", flush=True)
        sh("docker", "kill", "node")
        report(kind, stage, next_at)


for kind, shape in KINDS.items():
    one(kind, *shape)
