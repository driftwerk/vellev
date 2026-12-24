#!/usr/bin/env python3
"""DW-1021: tests of a vellev image before it goes to production, on made-up data.

  run.py memory IMAGE [--load production|steady|burst] [--minutes M]
  run.py wayback OLD NEW

Everything it makes is named dw1021-<run>-* and is removed at the end, apart
from the model volume (dw1021-models) and the results beside this file.
"""
import argparse, hashlib, http.client, json, multiprocessing as mp, os, random, re, subprocess, sys, time, urllib.parse, uuid

HERE = os.path.dirname(os.path.abspath(__file__))
KEY = "made-up-key"
S3 = "adobe/s3mock@sha256:ab01a6946750f451ca215a47e91030695b260e4003b8a5a6201d25029b8fca92"
RUN = time.strftime("%H%M%S")
NAME = f"dw1021-{RUN}"
NODE, PG, STORE, NET, CACHE = (f"{NAME}-{x}" for x in ("node", "pg", "s3", "net", "cache"))
OUT = None
REFUSED, REFUSED_LOCAL, REFUSED_OTHER, FIRST = mp.Value("q", 0), mp.Value("q", 0), mp.Value("q", 0), mp.Value("d", 0)


KEEP = mp.Value("q", 0)


def say(*words):
    line = time.strftime("%H:%M:%S ", time.gmtime()) + " ".join(str(w) for w in words)
    print(line, flush=True)
    if OUT:
        with open(OUT, "a") as f:
            f.write(line + "\n")


def sh(*args, check=True):
    done = subprocess.run(args, capture_output=True, text=True)
    if check and done.returncode:
        raise SystemExit(f"{' '.join(args)}\n{done.stdout}{done.stderr}")
    return done.stdout.strip()


def machine():
    others = sh("docker", "ps", "--format", "{{.Names}}").split()
    return {
        "load": open("/proc/loadavg").read().split()[:3],
        "cpus": os.cpu_count(),
        "mem_available_gib": round(int(next(l for l in open("/proc/meminfo") if "MemAvailable" in l).split()[1]) / 2**20, 1),
        "vellev_like_containers": [n for n in others if "vel" in n.lower() and not n.startswith(NAME)],
        "rustc": int(sh("pgrep", "-c", "rustc", check=False) or 0),
    }


def services():
    sh("docker", "network", "create", NET)
    sh("docker", "run", "-d", "--name", PG, "--network", NET, "-e", "POSTGRES_USER=vellev",
       "-e", "POSTGRES_PASSWORD=vellev", "-e", "POSTGRES_DB=vellev", "postgres:17")
    sh("docker", "run", "-d", "--name", STORE, "--network", NET, "-e",
       "COM_ADOBE_TESTING_S3MOCK_STORE_INITIAL_BUCKETS=vellev-data,vellev-backups", S3)
    for _ in range(60):
        pg = subprocess.run(["docker", "exec", PG, "pg_isready", "-h", "127.0.0.1", "-U", "vellev"], capture_output=True)
        s3 = subprocess.run(["docker", "exec", STORE, "wget", "-q", "-O", "/dev/null", "http://127.0.0.1:9090/vellev-data"], capture_output=True)
        if pg.returncode == 0 and s3.returncode == 0:
            return
        time.sleep(1)
    raise SystemExit("postgres or the store didn't start")


def start(image, **more):
    """The node as docker-compose.yml runs it in production, apart from the addresses."""
    env = {
        "VELLEV_LISTEN": "0.0.0.0:8080", "VELLEV_ADVERTISE_URL": "http://vellev:8080",
        "VELLEV_DATABASE_URL": f"postgres://vellev:vellev@{PG}:5432/vellev", "VELLEV_API_KEYS": KEY,
        "VELLEV_STORE": "s3://vellev-data", "VELLEV_BACKUP_STORE": "s3://vellev-backups",
        "AWS_ENDPOINT": f"http://{STORE}:9090", "AWS_ALLOW_HTTP": "true", "AWS_REGION": "hel1",
        "AWS_ACCESS_KEY_ID": "made-up", "AWS_SECRET_ACCESS_KEY": "made-up",
        "VELLEV_DATABASE_CONNECTIONS": "8", "VELLEV_LOCAL_MODELS": "1",
        "VELLEV_MODEL_DIR": "/var/lib/vellev/models", "VELLEV_CACHE_DIR": "/var/lib/vellev/cache",
        "VELLEV_MEMORY_MB": "512", "VELLEV_STOP_DELAY_SECS": "5", "VELLEV_DRAIN_SECS": "20",
        "VELLEV_METRICS_LISTEN": "0.0.0.0:9464", "RUST_LOG": "info", **more,
    }
    sh("docker", "run", "-d", "--name", NODE, "--network", NET, "--network-alias", "vellev",
       "--memory", os.environ.get("MEM", "2048m"), "--memory-swap", os.environ.get("MEM", "2048m"), "--cpus", "3", "--stop-timeout", "60",
       "-p", "127.0.0.1::8080", "-p", "127.0.0.1::9464",
       "-v", f"{CACHE}:/var/lib/vellev/cache", "-v", "dw1021-models:/var/lib/vellev/models",
       *[x for k, v in env.items() for x in ("-e", f"{k}={v}")], image, "serve")

    def why():
        state = sh("docker", "inspect", "-f", "status={{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}}", NODE, check=False)
        log = subprocess.run(["docker", "logs", "--tail", "60", NODE], capture_output=True, text=True)
        print(state, log.stdout, log.stderr, sep="\n", flush=True)

    def running():
        return sh("docker", "inspect", "-f", "{{.State.Running}}", NODE) == "true"
    time.sleep(1)
    if not running():
        why()
        raise SystemExit(f"the node stopped at once: {image}")
    port = int(sh("docker", "port", NODE, "8080").rsplit(":", 1)[1])
    began = time.time()
    while time.time() - began < 120 and running():
        try:
            if ask(port, "GET", "/health/ready", raw=True)[0] == 200:
                say(f"ready after {time.time() - began:.1f}s: {image}")
                return port
        except OSError:
            pass
        time.sleep(0.5)
    why()
    raise SystemExit(f"not ready: {image}")


def stop(kill=False):
    log = subprocess.run(["docker", "logs", NODE], capture_output=True, text=True)
    sh("docker", "kill" if kill else "stop", NODE)
    log = subprocess.run(["docker", "logs", NODE], capture_output=True, text=True)
    state = json.loads(sh("docker", "inspect", "-f", "{{json .State}}", NODE))
    sh("docker", "rm", NODE)
    text = log.stdout + log.stderr
    with open(OUT.replace(".txt", ".node.log"), "a") as f:
        f.write(f"\n===== node stopped, kill={kill}, exit={state['ExitCode']} =====\n{text}")
    say(f"warnings in log={sum('"level":"WARN"' in l for l in text.splitlines())}")
    bad = [l for l in text.splitlines() if " ERROR " in l or "panicked" in l or '"level":"ERROR"' in l]
    say(f"node stopped (kill={kill}): exit={state['ExitCode']} oom={state['OOMKilled']} errors in log={len(bad)}")
    for line in bad[:5]:
        say("   ", line[:300])
    return state, bad


def ask(port, method, path, body=None, raw=False, tries=60):
    data = body if isinstance(body, (bytes, type(None))) else json.dumps(body).encode()
    for attempt in range(tries):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=180)
        try:
            conn.request(method, path, data, {"authorization": f"Bearer {KEY}", "content-type": "application/json"})
            answer = conn.getresponse()
            text = answer.read()
        except OSError:
            if raw:
                raise
            time.sleep(1)
            continue
        finally:
            conn.close()
        if raw:
            return answer.status, text
        if answer.status == 429 and path.endswith("/changes"):
            which = REFUSED_LOCAL if "/tenants/local/" in path else REFUSED
            with which.get_lock():
                which.value += 1
            if which is REFUSED and not FIRST.value:
                FIRST.value = time.time()
        elif answer.status in (429, 502, 503, 504):
            with REFUSED_OTHER.get_lock():
                REFUSED_OTHER.value += 1
        if answer.status in (429, 502, 503, 504):
            time.sleep(min(float(answer.headers.get("retry-after") or 1), 5))
            continue
        if answer.status >= 400:
            raise RuntimeError(f"{method} {path}: {answer.status} {text[:400]!r}")
        return json.loads(text) if text else None
    raise RuntimeError(f"{method} {path}: no answer after {tries} tries")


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


# ── memory ────────────────────────────────────────────────────────────────


# Rows, rows a second and rows a request for each tenant, then searches a
# second and settings of the load's own. All vectors have 768 dimensions. Beside
# them the node embeds texts itself without a pause, 8 a request. No load forces
# a merge; the node merges as it does in production.
#
# Production on 23 Dec 2026: 28,304 rows in segments and up to 4,191 unflushed,
# in one tenant, and at most 9.3 write and search requests a second.
LOADS = {
    # Decides. Twice production's rows and three times its busiest rate of
    # requests. Production's data never reaches the 50,000 rows a flush waits
    # for, so this flushes every 10,000: a merge then rewrites about as many rows
    # as production has.
    "production": ({"one": (64_000, 100, 25)}, 20, {"VELLEV_FLUSH_ROWS": "10000"}),
    # Eight times production's rows, about a hundred times its rate.
    "steady": ({"one": (260_000, 800, 250), "two": (10_000, 30, 250), "three": (10_000, 30, 250)}, 5, {}),
    # Three tenants at once as fast as the node takes them.
    "burst": ({"one": (200_000, None, 250), "two": (200_000, None, 250), "three": (200_000, None, 250)}, 5, {}),
}


def fill(port, tenant, rows, rate, batch, deadline, acked):
    """Upserts rows with vectors of their own, some of them over older rows, so merges have work."""
    r = random.Random(tenant)
    pool = [json.dumps(vector(f"{tenant}{n}"))[1:-1].split(", ", 8) for n in range(400)]
    sent, began = 0, time.time()
    while sent < rows and time.time() < deadline:
        if rate:
            time.sleep(max(0, began + sent / rate - time.time()))
        changes = []
        for n in range(sent, min(sent + batch, rows)):
            tail = r.choice(pool)[8]
            head = ", ".join(str(round(r.uniform(-1, 1), 4)) for _ in range(8))
            changes.append('{"op":"upsert","collection":"notes","id":"%s","properties":{"text":"%s"},"vector":[%s, %s]}'
                           % (oid(n), words(n), head, tail))
        for _ in range(max(1, batch // 20)):
            n = r.randrange(sent + 1)
            if n < sent:
                changes.append(json.dumps({"op": "patch", "collection": "notes", "id": oid(n), "properties": {"text": words(n) + " again"}}))
        ask(port, "POST", f"/v1/tenants/{tenant}/changes", ('{"changes":[' + ",".join(changes) + "]}").encode(), tries=600)
        sent = min(sent + batch, rows)
        acked.value = sent


def embed(port, deadline, acked):
    """The node embeds these itself, so its model stays loaded, as in production."""
    n = 0
    while time.time() < deadline:
        ask(port, "POST", "/v1/tenants/local/changes", {"changes": [
            {"op": "upsert", "collection": "notes", "id": oid(n + i), "properties": {"text": words(n + i, 80)}} for i in range(8)]}, tries=600)
        n += 8
        acked.value = n


def search(port, tenants, rate, deadline, asked, slowest):
    n, began = 0, time.time()
    while time.time() < deadline:
        time.sleep(max(0, began + n / rate - time.time()))
        asked_at = time.time()
        ask(port, "POST", f"/v1/tenants/{tenants[n % len(tenants)]}/collections/notes/nearest", {"vector": vector(n), "limit": 10}, tries=600)
        n += 1
        asked.value = n
        slowest.value = max(slowest.value, time.time() - asked_at)


def cgroup():
    text = sh("docker", "exec", NODE, "sh", "-c",
              "cd /sys/fs/cgroup; echo current $(cat memory.current); echo peak $(cat memory.peak 2>/dev/null || echo 0); "
              "echo limit $(cat memory.max); grep -E '^(anon|file|file_dirty|file_mapped|kernel) ' memory.stat; cat memory.events", check=False)
    return {k: int(v) for k, v in (l.split() for l in text.splitlines()) if v.isdigit()}


def metrics(port):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        conn.request("GET", "/metrics")
        return conn.getresponse().read().decode()
    except OSError:
        return ""
    finally:
        conn.close()


def metric(text, *needles):
    return sum(float(l.rsplit(" ", 1)[1]) for l in text.splitlines() if not l.startswith("#") and all(n in l for n in needles))


def merges(text):
    found = re.findall(r"^vellev_merges_ended_total(\{[^}]*\})? ([0-9.e+]+)$", text, re.M)
    return {re.sub(r'[{}"]|[a-z_]+=', "", labels) or "all": int(float(n)) for labels, n in found if float(n)}


def used(m):
    """What the node says its memory is used for, in MiB."""
    def mib(*needles):
        return int(metric(m, *needles)) >> 20
    return {
        "anon": mib("vellev_cgroup_memory_stat_bytes", '"anon"'), "file": mib("vellev_cgroup_memory_stat_bytes", '"file"'),
        "rust_heap": mib("vellev_allocator_allocated_bytes"), "rust_heap_resident": mib("vellev_allocator_resident_bytes"),
        "outside_rust_heap (the model)": mib("vellev_cgroup_memory_stat_bytes", '"anon"') - mib("vellev_allocator_resident_bytes"),
        "tenants_at_rest": mib("vellev_tenants_resident_bytes", '"rows"'), "unflushed": mib("vellev_unflushed_bytes"),
        "unflushed_rows": int(metric(m, "vellev_unflushed_rows")), "largest_merge_build": mib("vellev_merge_build_largest_bytes"),
    }


def memory(image, load, minutes):
    writers, searches, settings = LOADS[load]
    say(f"load: {load} {LOADS[load]}")
    say("machine before:", json.dumps(machine()))
    services()
    backup_at = int(os.environ.get("BACKUP_AT", "0"))
    if backup_at:  # one backup of the biggest tenant at a fixed second, and none scheduled
        settings = {**settings, "VELLEV_BACKUPS_SCHEDULED": "false"}
    port = start(image, VELLEV_CACHE_MAX="64GiB", **settings)
    mport = int(sh("docker", "port", NODE, "9464").rsplit(":", 1)[1])

    def sample(path=OUT.replace(".txt", ".series.jsonl"), t0=time.time()):
        want = re.compile(r"flush|merge|segment|unflushed|cgroup|allocator|held|tenants_resident|shadow|writes_")
        with open(path, "a") as f:
            while True:
                try:
                    lines = [l for l in metrics(mport).splitlines() if not l.startswith("#") and want.search(l) and "_bucket" not in l]
                    f.write(json.dumps({"t": round(time.time() - t0, 1), "m": lines, "cg": cgroup()}) + "\n")
                    f.flush()
                except Exception:
                    pass
                time.sleep(2)
    mp.get_context("fork").Process(target=sample, daemon=True).start()
    tenants = list(writers)
    for tenant in tenants:
        collection(port, tenant, "notes")
    collection(port, "local", "notes", local=True)
    say("loading the model (a download the first time)")
    ask(port, "PUT", f"/v1/tenants/local/collections/notes/objects/{oid(10**9)}", {"properties": {"text": "warm up"}}, tries=600)
    began, deadline = time.time(), time.time() + minutes * 60
    acked = {t: mp.Value("q", 0) for t in tenants + ["local", "searches"]}
    slowest = mp.Value("d", 0)
    jobs = [mp.Process(target=fill, args=(port, t, *writers[t], deadline, acked[t])) for t in tenants]
    side = [mp.Process(target=embed, args=(port, deadline, acked["local"])),
            mp.Process(target=search, args=(port, tenants, searches, deadline, acked["searches"], slowest))]
    for job in jobs + side:
        job.start()
    if backup_at:
        def back_up():
            time.sleep(max(0, began + backup_at - time.time()))
            say(f"backup of one asked at {time.time() - began:.0f}s with {acked['one'].value} rows acknowledged")
            answer = ask(port, "POST", "/v1/tenants/one/backups", raw=True)
            say(f"backup of one answered {answer[0]} at {time.time() - began:.0f}s: {answer[1][:600]}")
            text = sh("docker", "exec", STORE, "wget", "-q", "-O", "-", "http://127.0.0.1:9090/vellev-backups?list-type=2&max-keys=1000", check=False)
            sizes = sorted((int(x) for x in re.findall(r"<Size>([0-9]+)</Size>", text)), reverse=True)
            say(f"backup files: {len(sizes)}, {sum(sizes) >> 20} MiB in all, largest MiB {[x >> 20 for x in sizes[:8]]}")
        mp.get_context("fork").Process(target=back_up, daemon=True).start()
    top, at = {"current": 0, "anon": 0}, {}
    last, at_peak = 0, {}
    # Once the writers are done, a minute and a half for the merges they left.
    settled = None
    while any(j.is_alive() for j in jobs) or not settled or time.time() < settled:
        if not settled and not any(j.is_alive() for j in jobs):
            settled = time.time() + 90
            say(f"writers finished at {time.time() - began:.0f}s")
        now = cgroup()
        if REFUSED.value and "at_first_refusal" not in at:
            m = metrics(mport)
            at["at_first_refusal"] = {**used(m), "seconds_in": round(time.time() - began), "rows_acked": sum(acked[t].value for t in tenants)}
            say("at first refusal:", json.dumps(at["at_first_refusal"]))
        if now.get("anon", 0) > top["anon"]:
            at_peak = used(metrics(mport)) or at_peak
            at_peak["seconds_in"] = round(time.time() - began)
        for k in top:
            top[k] = max(top[k], now.get(k, 0))
        if time.time() - last > 30:
            last = time.time()
            m = metrics(mport)
            say(f"t={last - began:.0f}s anon={now.get('anon', 0) >> 20}MiB current={now.get('current', 0) >> 20}MiB "
                f"segments={metric(m, 'vellev_segments '):.0f} merges={merges(m)} "
                f"line_stops={metric(m, 'vellev_hard_line_stops_total'):.0f} "
                + " ".join(f"{k}={v.value}" for k, v in acked.items()) + f" refused={REFUSED.value}/{REFUSED_LOCAL.value}/{REFUSED_OTHER.value} load={os.getloadavg()[0]:.1f}")
        if sh("docker", "inspect", "-f", "{{.State.Running}}", NODE) != "true":
            say("THE NODE DIED")
            for job in jobs + side:
                job.terminate()
            break
        time.sleep(1)
    for job in side:
        job.terminate()
        job.join()
    failed = [j.exitcode for j in jobs if j.exitcode]
    alive = sh("docker", "inspect", "-f", "{{.State.Running}}", NODE) == "true"
    end, m = cgroup() if alive else {}, metrics(mport)
    lost = []
    if alive:
        for t in tenants:
            held = ask(port, "POST", f"/v1/tenants/{t}/collections/notes/count", {})
            say(f"{t}: acknowledged {acked[t].value}, holds {held}")
            if held.get("count", held.get("objects")) != acked[t].value:
                lost.append(t)
    say("machine after:", json.dumps(machine()))
    state, bad = stop()
    after_restart = None
    if not alive:  # the same image on the same volume, database and store: what was acknowledged must be there
        try:
            time.sleep(35)
            again = start(image, VELLEV_CACHE_MAX="64GiB", **settings)
            after_restart = {}
            for t in tenants + ["local"]:
                held = ask(again, "POST", f"/v1/tenants/{t}/collections/notes/count", {})
                held = held.get("count", held.get("objects"))
                after_restart[t] = {"acknowledged": acked[t].value, "holds": held}
                say(f"after restart {t}: acknowledged {acked[t].value}, holds {held}")
                if held < acked[t].value:
                    lost.append(t)
            stop()
        except BaseException as e:  # kept for a look: nothing is removed
            say(f"ROWS NOT CHECKED after the kill: {e!r}; containers and volume of {NAME} are kept")
            KEEP.value = 1
    result = {
        "after_restart": after_restart,
        "image": image, "load": load, "limit_mib": end.get("limit", 0) >> 20, "peak_mib": end.get("peak", 0) >> 20,
        "highest_anon_mib": top["anon"] >> 20, "highest_current_mib": top["current"] >> 20,
        "oom": end.get("oom"), "oom_kill": end.get("oom_kill"), "times_at_limit": end.get("max"),
        "memory_at_highest_anon_mib": at_peak, "slowest_search_s": round(slowest.value, 2), "wanted": {k: v[0] for k, v in writers.items()}, "died": not alive, "oom_killed": state["OOMKilled"], "log_errors": len(bad), "writers_failed": failed,
        "merges": merges(m), "largest_merge_build_mib": int(metric(m, "vellev_merge_build_largest_bytes")) >> 20,
        "hard_line_stops": metric(m, "vellev_hard_line_stops_total"), "tenants_whose_count_differs": lost,
        "acknowledged": {k: v.value for k, v in acked.items()}, "seconds": round(time.time() - began),
        "writes_refused": REFUSED.value, "embed_writes_refused": REFUSED_LOCAL.value, "other_retried": REFUSED_OTHER.value,
        "first_refusal_s": round(FIRST.value - began) if FIRST.value else None,
    }
    finished = all(acked[t].value == writers[t][0] for t in tenants)
    ok = finished and alive and not state["OOMKilled"] and not end.get("oom_kill") and not failed and not lost and result["merges"].get("committed", 0) > 0
    say("RESULT memory", "PASS" if ok else "FAIL", json.dumps(result))
    return ok


# ── the way back ──────────────────────────────────────────────────────────

ALL = [("chat", "saves"), ("hub", "memories"), ("hub", "vectors")]


def upserts(port, tenant, name, numbers, note):
    local = name != "vectors"
    changes = [{"op": "upsert", "collection": name, "id": oid(n), "properties": {"text": f"{note} {n} {words(n)}"},
                **({} if local else {"vector": vector(n)})} for n in numbers]
    for i in range(0, len(changes), 100):
        ask(port, "POST", f"/v1/tenants/{tenant}/changes", {"changes": changes[i:i + 100]})


def everything(port):
    """Every object, whole, of every collection, and what a few searches answer."""
    held = {}
    for tenant, name in ALL:
        objects, after = {}, None
        while True:
            page = ask(port, "POST", f"/v1/tenants/{tenant}/collections/{name}/list",
                       {"limit": 500, "vectors": True, **({"after": after} if after else {})})
            rows = page["objects"]
            for row in rows:
                objects[row["id"]] = hashlib.sha256(json.dumps([row.get("properties"), row.get("vector")], sort_keys=True).encode()).hexdigest()
            if len(rows) < 500:
                break
            after = rows[-1]["id"]
        found = [hit["id"] for hit in ask(port, "POST", f"/v1/tenants/{tenant}/collections/{name}/keyword", {"text": "heron quartz", "limit": 10})["results"]]
        near = [hit["id"] for hit in ask(port, "POST", f"/v1/tenants/{tenant}/collections/{name}/nearest", {"vector": vector(7), "limit": 10})["results"]]
        held[f"{tenant}/{name}"] = {"objects": objects, "keyword": found, "nearest": near}
    return held


def compare(label, before, after):
    ok = True
    for name, was in before.items():
        now = after[name]
        gone = was["objects"].keys() - now["objects"].keys()
        new = now["objects"].keys() - was["objects"].keys()
        changed = [k for k in was["objects"].keys() & now["objects"].keys() if was["objects"][k] != now["objects"][k]]
        same = [was[k] == now[k] for k in ("keyword", "nearest")]
        ok &= not gone and not new and not changed and all(same)
        say(f"  {label} {name}: {len(now['objects'])} objects, missing={len(gone)} extra={len(new)} changed={len(changed)} same keyword/nearest answers={same}")
    return ok


def psql(query):
    return sh("docker", "exec", PG, "psql", "-U", "vellev", "-d", "vellev", "-Atc", query, check=False)


def writes(port, base, note):
    """New rows, changed rows, patched rows and deletes, in each collection."""
    for tenant, name in ALL:
        upserts(port, tenant, name, range(base, base + 300), note)
        upserts(port, tenant, name, range(0, 40), f"{note} over")
        path = f"/v1/tenants/{tenant}"
        ask(port, "POST", path + "/changes", {"changes": [
            {"op": "patch", "collection": name, "id": oid(n), "properties": {"text": f"{note} patched {words(n)}"}} for n in range(50, 60)]
            + [{"op": "delete", "collection": name, "id": oid(n)} for n in range(base + 5, base + 15)]})
        text = f"{note} read back"
        ask(port, "PUT", f"{path}/collections/{name}/objects/{oid(base + 1)}", {"properties": {"text": text}, **({"vector": vector(1)} if name == "vectors" else {})})
        got = ask(port, "GET", f"{path}/collections/{name}/objects/{oid(base + 1)}")
        assert got["properties"]["text"] == text, got


def schema():
    return (f"migrations={psql('SELECT count(*) FROM vellev.schema_version')} "
            f"cluster={psql('SELECT row_to_json(c) FROM vellev.cluster c')}")


def stored():
    """How many files of each kind the store holds, so segments and merges are seen in either version."""
    kinds, token = {}, ""
    while True:
        text = sh("docker", "exec", STORE, "wget", "-q", "-O", "-",
                  f"http://127.0.0.1:9090/vellev-data?list-type=2&max-keys=1000{token}")
        for key in re.findall(r"<Key>([^<]+)</Key>", text):
            kind = re.sub(r"[0-9a-f-]{8,}|[0-9]+", "*", key.split("/", 2)[-1])
            kinds[kind] = kinds.get(kind, 0) + 1
        more = re.search(r"<NextContinuationToken>([^<]+)<", text)
        if not more:
            return dict(sorted(kinds.items()))
        token = "&continuation-token=" + urllib.parse.quote(more[1], safe="")


def wayback(old, new):
    say("machine before:", json.dumps(machine()))
    services()
    # Flushed every 200 rows, so there are segments and merges to read, not only logs.
    # The cache's limit stays set throughout: going back changes the image alone.
    small = {"VELLEV_FLUSH_ROWS": "200", "VELLEV_CACHE_MAX": "64GiB"}
    oks, errors = [], 0

    def step(image, label, base, before=None, kill=False):
        nonlocal errors
        port = start(image, **small)
        say(f"{label}: {schema()}")
        if before:
            oks.append(compare(f"{label}, as found:", before, everything(port)))
        else:
            collection(port, "chat", "saves", local=True)
            collection(port, "hub", "memories", local=True)
            collection(port, "hub", "vectors")
        writes(port, base, label.split()[0] + str(base))
        time.sleep(20)
        if image == new:
            for tenant in ("chat", "hub"):
                ask(port, "POST", f"/v1/tenants/{tenant}/backups")
        say(f"{label}: wrote; {schema()} files={json.dumps(stored())}")
        held = everything(port)
        state, bad = stop(kill)
        errors += len(bad)
        return held

    held = step(old, "old, first", 0)
    held = step(new, "new, migrates", 1000, held)
    held = step(old, "old, way back", 2000, held)
    held = step(old, "old, restarted", 3000, held)
    held = step(new, "new, again", 4000, held, kill=True)
    say("the new node was killed, not stopped, before this one")
    held = step(old, "old, after a kill", 5000, held)
    ok = all(oks) and not errors
    say("machine after:", json.dumps(machine()))
    say("RESULT wayback", "PASS" if ok else "FAIL", json.dumps({"old": old, "new": new, "comparisons": oks, "log_errors": errors}))
    return ok


def clean():
    for name in (NODE, PG, STORE):
        sh("docker", "rm", "-fv", name, check=False)
    sh("docker", "volume", "rm", CACHE, check=False)
    sh("docker", "network", "rm", NET, check=False)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("test", choices=["memory", "wayback"])
    p.add_argument("images", nargs="+")
    p.add_argument("--load", choices=list(LOADS), default="steady")
    p.add_argument("--minutes", type=float, default=12)
    a = p.parse_args()
    # One run of the branch is enough: skip its repeat once it has a result.
    third = f"{HERE}/run3.log"
    if "merged2" in a.images[0] and os.path.exists(third) and "RESULT" in open(third).read():
        print("RESULT skipped: the branch already has its run")
        sys.exit(0)
    # Nothing more is started on an older main (52c5ae47), the branch's cd85ef8 included.
    if a.images[0] in ("vellev:dw1052-main52", "vellev:dw1052-merged2"):
        print("RESULT skipped: built on an older main")
        sys.exit(0)
    OUT = f"{HERE}/{a.test}-{RUN}.txt"
    try:
        ok = memory(a.images[0], a.load, a.minutes) if a.test == "memory" else wayback(*a.images)
    finally:
        if not KEEP.value:
            clean()
    sys.exit(0 if ok else 1)
