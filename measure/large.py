#!/usr/bin/env python3
"""DW-1123: what a backup of a tenant with large files takes in memory and time.

  large.py IMAGE [backlog|queue]

With backlog, the rows are all left unflushed. Exits 1 if any figure is missing,
or the tenant has not the four files over 64 MiB or the backlog it was to have.
"""
import json, random, re, subprocess, sys, threading, time
import run
from run import ask, sh

ROUNDS, ROUND, BATCH, LARGE = 4, 50_000, 250, 64 << 20


def anon(pid):
    for line in open(f"/proc/{pid}/status"):
        if line.startswith("RssAnon:"):
            return int(line.split()[1]) * 1024
    raise SystemExit("no RssAnon")


def serving():
    """The node's own process: the container's first is tini, whose child it is."""
    tini = int(sh("docker", "inspect", "-f", "{{.State.Pid}}", run.NODE))
    with open(f"/proc/{tini}/task/{tini}/children") as f:
        children = [int(child) for child in f.read().split()]
    named = {}
    for child in children:
        with open(f"/proc/{child}/comm") as f:
            named[child] = f.read().strip()
    found = [child for child, name in named.items() if name == "vellev"]
    if len(found) != 1:
        raise SystemExit(f"no one vellev under {tini}: {named}")
    return found[0]


def load(port, mport, rounds, rows, flushed, tenant="one"):
    r = random.Random(1)
    pool = [", ".join(str(round(r.uniform(-1, 1), 4)) for _ in range(760)) for _ in range(400)]
    letters = "abcdefghijklmnopqrstuvwxyz "
    texts = ["".join(r.choice(letters) for _ in range(1600)) for _ in range(400)]
    for turn in range(rounds):
        for start in range(turn * rows, (turn + 1) * rows, BATCH):
            changes = []
            for n in range(start, start + BATCH):
                head = ", ".join(str(round(r.uniform(-1, 1), 4)) for _ in range(8))
                changes.append('{"op":"upsert","collection":"notes","id":"%s","properties":{"text":"%s"},"vector":[%s, %s]}'
                               % (run.oid(n), r.choice(texts), head, r.choice(pool)))
            ask(port, "POST", f"/v1/tenants/{tenant}/changes", ('{"changes":[' + ",".join(changes) + "]}").encode(), tries=600)
        for _ in range(600):
            m = run.metrics(mport)
            if m and (not flushed or run.metric(m, "vellev_unflushed_rows") < 1000):
                break
            time.sleep(1)
        else:
            raise SystemExit("never flushed")
        run.say(f"round {turn + 1} flushed; {run.used(m)}")


def listed():
    text = sh("docker", "exec", run.STORE, "wget", "-q", "-O", "-",
              "http://127.0.0.1:9090/vellev-backups?list-type=2&max-keys=1000")
    return sorted((int(x) for x in re.findall(r"<Size>([0-9]+)</Size>", text)), reverse=True)


def main(image, backlog):
    run.OUT = f"{run.HERE}/large-{run.RUN}.txt"
    run.services()
    port = run.start(image, VELLEV_CACHE_MAX="64GiB", VELLEV_BACKUPS_SCHEDULED="false",
                     VELLEV_MEMORY_MB="4096", VELLEV_MERGE_BUILD_BYTES="100000000", VELLEV_LOCAL_MODELS="1",
                     VELLEV_FLUSH_ROWS="200000" if backlog else "50000")
    mport = int(sh("docker", "port", run.NODE, "9464").rsplit(":", 1)[1])
    pid = serving()
    ask(port, "PUT", "/v1/tenants/one")
    ask(port, "PUT", "/v1/tenants/one/collections/notes", {
        "name": "notes", "embedding": {"provider": "none", "model": "client", "dimensions": 768},
        "properties": [{"name": "text", "data_type": "text"}]})
    load(port, mport, *((1, 150_000, False) if backlog else (ROUNDS, ROUND, True)))
    log = subprocess.run(["docker", "logs", run.NODE], capture_output=True, text=True)
    run.say("log lines naming a model:", [line[:200] for line in (log.stdout + log.stderr).splitlines() if "model" in line.lower()][:5])

    searches, stop = [], threading.Event()

    def search():
        n = 0
        while not stop.is_set():
            asked = time.time()
            status = ask(port, "POST", "/v1/tenants/one/collections/notes/nearest",
                         {"vector": run.vector(n % 50), "limit": 10}, raw=True)[0]
            if status == 200:
                searches.append((asked, time.time() - asked))
            n += 1
            time.sleep(max(0, asked + 0.2 - time.time()))
    threading.Thread(target=search, daemon=True).start()

    # Still: within 8 MiB for half a minute, after the merges and the frees.
    held = []
    began = time.time()
    while time.time() - began < 600:
        held = (held + [anon(pid)])[-60:]
        if len(held) == 60 and max(held) - min(held) < 8 << 20:
            break
        time.sleep(0.5)
    else:
        raise SystemExit("never still")
    baseline = sorted(held[-10:])[5]
    if baseline < 100 << 20:
        raise SystemExit(f"a baseline of {baseline >> 20} MiB is not the node's")

    peak, done = [baseline], threading.Event()

    def watch():
        while not done.is_set():
            peak[0] = max(peak[0], anon(pid))
            time.sleep(0.02)
    watcher = threading.Thread(target=watch)
    watcher.start()
    unflushed = int(run.metric(run.metrics(mport), "vellev_unflushed_rows"))
    asked = time.time()
    status, answer = ask(port, "POST", "/v1/tenants/one/backups", raw=True)[:2]
    ended = time.time()
    time.sleep(1)
    done.set()
    watcher.join()
    stop.set()
    if status not in (200, 201):
        raise SystemExit(f"backup answered {status}: {answer[:600]}")
    sizes = listed()
    large = [s >> 20 for s in sizes if s > LARGE]

    def times(since, until):
        t = sorted(took for at, took in searches if since <= at < until)
        if not t:
            raise SystemExit("no searches in a window")
        return {"n": len(t), "p50_ms": round(t[len(t) // 2] * 1000, 1), "max_ms": round(t[-1] * 1000, 1)}
    figures = {
        "image": image, "unflushed_rows": unflushed, "baseline_mib": baseline >> 20, "peak_above_mib": (peak[0] - baseline) >> 20,
        "backup_secs": round(ended - asked, 2), "files": len(sizes), "total_mib": sum(sizes) >> 20,
        "over_64mib": large, "search_before": times(asked - 20, asked), "search_during": times(asked, ended),
    }
    run.say("FIGURES", json.dumps(figures))
    if backlog and unflushed < 100_000:
        raise SystemExit(f"only {unflushed} rows unflushed")
    if not backlog and len(large) < 4:
        raise SystemExit(f"only {len(large)} files over 64 MiB")


def create(port, tenant):
    ask(port, "PUT", f"/v1/tenants/{tenant}")
    ask(port, "PUT", f"/v1/tenants/{tenant}/collections/notes", {
        "name": "notes", "embedding": {"provider": "none", "model": "client", "dimensions": 768},
        "properties": [{"name": "text", "data_type": "text"}]})


def queue(image):
    """How long a small tenant's backup takes, alone and behind four large ones."""
    run.OUT = f"{run.HERE}/large-{run.RUN}.txt"
    run.services()
    port = run.start(image, VELLEV_CACHE_MAX="64GiB", VELLEV_BACKUPS_SCHEDULED="false",
                     VELLEV_MEMORY_MB="4096", VELLEV_MERGE_BUILD_BYTES="100000000", VELLEV_LOCAL_MODELS="1")
    mport = int(sh("docker", "port", run.NODE, "9464").rsplit(":", 1)[1])
    bigs = ["big1", "big2", "big3", "big4"]
    for tenant in bigs + ["small", "alone"]:
        create(port, tenant)
    for tenant in bigs:
        load(port, mport, 1, ROUND, True, tenant)
    for tenant in ["small", "alone"]:
        load(port, mport, 1, 1_000, False, tenant)
    time.sleep(30)
    took = {}

    def back_up(tenant):
        asked = time.time()
        status, answer = ask(port, "POST", f"/v1/tenants/{tenant}/backups", raw=True)[:2]
        if status not in (200, 201):
            print(f"backup of {tenant} answered {status}: {answer[:600]}", flush=True)
            return
        took[tenant] = (asked, time.time())
    back_up("alone")
    large = [threading.Thread(target=back_up, args=(tenant,)) for tenant in bigs]
    for thread in large:
        thread.start()
    time.sleep(0.5)
    back_up("small")
    for thread in large:
        thread.join()
    if len(took) != 6:
        raise SystemExit(f"backups made: {sorted(took)}")
    secs = {tenant: round(ended - asked, 2) for tenant, (asked, ended) in took.items()}
    still = [t for t in bigs if took[t][1] > took["small"][0]]
    run.say("FIGURES", json.dumps({"image": image, "case": "queue", "small_alone_secs": secs["alone"],
                                   "small_behind_four_secs": secs["small"], "large_secs": [secs[t] for t in bigs],
                                   "large_under_way_when_small_asked": len(still)}))
    if len(still) < 4:
        raise SystemExit(f"only {len(still)} large backups under way")


def ready(image):
    """Only that the image starts, with the settings of both kinds of case."""
    for flush_rows in ("50000", "200000"):
        run.services()
        run.start(image, VELLEV_CACHE_MAX="64GiB", VELLEV_BACKUPS_SCHEDULED="false", VELLEV_MEMORY_MB="4096",
                  VELLEV_MERGE_BUILD_BYTES="100000000", VELLEV_LOCAL_MODELS="1", VELLEV_FLUSH_ROWS=flush_rows)
        log = subprocess.run(["docker", "logs", run.NODE], capture_output=True, text=True)
        print([line[:200] for line in (log.stdout + log.stderr).splitlines() if "model" in line.lower()], flush=True)
        run.clean()


if __name__ == "__main__":
    try:
        if sys.argv[2:] == ["ready"]:
            ready(sys.argv[1])
        elif sys.argv[2:] == ["queue"]:
            queue(sys.argv[1])
        else:
            main(sys.argv[1], sys.argv[2:] == ["backlog"])
    finally:
        run.clean()
