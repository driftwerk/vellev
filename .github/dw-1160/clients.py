"""DW-1160: the writers, the embedder and the searcher, each a process of its own."""
import concurrent.futures, http.client, json, multiprocessing, os, random, threading, time

from common import *

mp = multiprocessing.get_context("spawn")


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


def embed(port, size, pause, done, acked):
    """The node embeds these itself, so its model stays loaded."""
    n = 0
    while not done.is_set():
        ask(port, "POST", "/v1/tenants/local/changes", {"changes": [
            {"op": "upsert", "collection": "notes", "id": oid(n + i), "properties": {"text": words(n + i, 80)}}
            for i in range(size)]}, tries=600)
        n += size
        acked.value = n
        done.wait(pause)


def search(port, tenants, rate, done, path):
    """Searches sent at the rate whether or not the last was answered. One line each: when it was
    due, how long from then until it was answered, and its status (0: no answer)."""
    began, lock = time.time(), threading.Lock()
    with open(path, "w", buffering=1) as out, concurrent.futures.ThreadPoolExecutor(64) as pool:
        def one(n, due):
            try:
                status = ask(port, "POST", f"/v1/tenants/{tenants[n % len(tenants)]}/collections/notes/nearest",
                             {"vector": vector(n), "limit": 10}, raw=True, timeout=30)[0]
            except (OSError, http.client.HTTPException):
                status = 0
            if time.time() - due > 30:
                status = 0
            with lock:
                out.write(f"{due} {time.time() - due} {status}\n")

        n = 0
        while not done.is_set():
            due = began + n / rate
            time.sleep(max(0, due - time.time()))
            pool.submit(one, n, due)
            n += 1


def searched(path, since=0, until=float("inf")):
    """Of the searches under way at any time in the window: how many, how many failed or timed
    out, and their p50 and p99 in ms."""
    with open(path) as f:
        rows = [line.split() for line in f if line.endswith("\n")]
    rows = [(float(a), float(b), int(c)) for a, b, c in rows]
    rows = [r for r in rows if r[0] + r[1] >= since and r[0] <= until]
    if not rows:
        return {"searches": 0, "failed": 0, "p50_ms": None, "p99_ms": None}
    took = sorted(r[1] for r in rows)

    def at(q):
        return round(1000 * took[min(len(took) - 1, int(q * len(took)))], 1)

    return {"searches": len(rows), "failed": sum(r[2] != 200 for r in rows), "p50_ms": at(0.5), "p99_ms": at(0.99)}


class Clients:
    def __init__(self, port, tag, tenants, rate, embed_size, embed_pause):
        self.done = mp.Event()
        self.embedded = mp.Value("q", 0)
        self.path = os.path.join(OUT_DIR, f"{tag}.searches")
        self.side = [mp.Process(target=embed, args=(port, embed_size, embed_pause, self.done, self.embedded)),
                     mp.Process(target=search, args=(port, tenants, rate, self.done, self.path))]
        for job in self.side:
            # So that a run that fails part way doesn't wait for them.
            job.daemon = True
        for job in self.side:
            job.start()

    def alive(self):
        return all(job.is_alive() for job in self.side)

    def finish(self):
        self.done.set()
        for job in self.side:
            job.join(700)
            if job.is_alive():
                job.kill()


def warm_up(port):
    collection(port, "local", "notes", local=True)
    ask(port, "PUT", f"/v1/tenants/local/collections/notes/objects/{oid(10**9)}", {"properties": {"text": "warm up"}}, tries=600)
