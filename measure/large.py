#!/usr/bin/env python3
"""DW-1123: what a backup of a tenant with large files takes in memory and time.

  large.py IMAGE [backlog]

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


def load(port, mport, rounds, rows, flushed):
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
            ask(port, "POST", "/v1/tenants/one/changes", ('{"changes":[' + ",".join(changes) + "]}").encode(), tries=600)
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
                     VELLEV_MEMORY_MB="4096", VELLEV_MERGE_BUILD_BYTES="100000000", VELLEV_LOCAL_MODELS="0",
                     VELLEV_FLUSH_ROWS="200000" if backlog else "50000")
    mport = int(sh("docker", "port", run.NODE, "9464").rsplit(":", 1)[1])
    pid = int(sh("docker", "inspect", "-f", "{{.State.Pid}}", run.NODE))
    ask(port, "PUT", "/v1/tenants/one")
    ask(port, "PUT", "/v1/tenants/one/collections/notes", {
        "name": "notes", "embedding": {"provider": "none", "model": "client", "dimensions": 768},
        "properties": [{"name": "text", "data_type": "text"}]})
    load(port, mport, *((1, 150_000, False) if backlog else (ROUNDS, ROUND, True)))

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


if __name__ == "__main__":
    try:
        main(sys.argv[1], sys.argv[2:] == ["backlog"])
    finally:
        run.clean()
