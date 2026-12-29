"""DW-1214 scratch: what a first read peaks at on a 2 GiB node, step 1 and 2.

final.py trial|250|300|340|380|501|small TRY

Images tagged vellev:step1 and vellev:step2 carry the measurement patch;
vellev:step1-plain and vellev:step2-plain (250 MiB jobs only) do not.

The state is made once per job, on 4 GiB, by the step 1 image: published rows,
then writes that stay unflushed as no segment can be stored. Every run restarts
from that saved state on 2 GiB, page cache dropped, and only reads.
"""
import json, os, random, subprocess, sys, threading, time, urllib.error, urllib.request, uuid

BASE, METRICS = "http://127.0.0.1:58152", "http://127.0.0.1:58153"
ROWS_A_WRITE, PUBLISHED_WRITES = 15250, 15
# The published rows are flushed three writes at a time, and each flush waited
# for, so that none is left unflushed to be counted with the backlog.
PUBLISHED_FLUSH_WRITES = 3
# No flush is due while the backlog is written: what is unflushed stays counted.
FILL_FLUSH_ROWS = 100_000
# High on the filling node, so that it takes the whole backlog: a tenant whose
# flushes fail may hold a quarter of the bound.
FILL_BOUND_MIB = 2048
# And its one tenant may take half its memory: at the default quarter the fourth
# write of the 501 size is refused. Measured nodes keep their defaults.
FILL_TENANT_PERCENT = 50
FILLER = "vellev:" + os.environ.get("FILL_IMAGE", "step1")

JOB, TRY = sys.argv[1], int(sys.argv[2])
# Job: the size's number, the MiB asked, the rows of each unflushed write.
SHAPES = {
    "trial": (1, 250, [15250, 15250]),
    "250": (1, 250, [15250, 15250]),
    "300": (2, 300, [15250, 15250, 6100]),
    "340": (3, 340, [15250, 15250, 11000]),
    "380": (4, 380, [15250] * 3),
    "501": (5, 501, [15250] * 4),
    "small": (6, 250, [61] * 500),
}
SIZE_NO, SIZE, WRITES = SHAPES[JOB]

S1, S2 = "step1", "step2"
AT_250 = {
    1: [(S1, "patched"), (S2, "patched"), (S1, "decay"), (S2, "decay"), (S1, "unpatched"), (S2, "unpatched")],
    2: [(S2, "decay"), (S1, "decay"), (S2, "unpatched"), (S1, "unpatched"), (S2, "patched"), (S1, "patched")],
    3: [(S1, "unpatched"), (S2, "unpatched"), (S1, "patched"), (S2, "patched"), (S1, "decay"), (S2, "decay")],
}
if JOB == "trial":
    RUNS = [(S1, "patched"), (S2, "patched")]
elif JOB == "250":
    RUNS = AT_250[TRY]
else:
    order = (S1, S2) if (SIZE_NO + TRY) % 2 == 0 else (S2, S1)
    RUNS = [(step, "patched") for step in order]

FIELDS = ("allocated", "active", "resident", "retained", "dirty", "muzzy", "anon")

rng = random.Random(TRY)
WORDS = [f"w{i}" for i in range(20000)]


def sh(*args, check=True):
    got = subprocess.run(args, capture_output=True, text=True)
    if check and got.returncode:
        sys.exit(f"{args}: {got.returncode}: {got.stderr}")
    return got.stdout


def call(method, path, body=None, timeout=600, base=BASE):
    headers = {"authorization": "Bearer dev-key", "content-type": "application/json",
               "x-vellev-request": str(uuid.uuid4())}
    req = urllib.request.Request(base + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except Exception as e:  # a node dying mid-answer raises more than OSError
        return 0, repr(e).encode()


def text(length):
    words, size = [], 0
    while size < length:
        words.append(rng.choice(WORDS))
        size += len(words[-1]) + 1
    return " ".join(words)[:length]


POOL = [json.dumps({"body": text(940)}) for _ in range(500)]


def changes(first, count):
    return ('{"changes":[' + ",".join(
        '{"op":"upsert","collection":"docs","id":"%s","properties":%s}' % (uuid.UUID(int=n + 1), POOL[n % len(POOL)])
        for n in range(first, first + count)) + "]}").encode()


def gauge(name):
    status, said = call("GET", "/metrics", timeout=5, base=METRICS)
    if status != 200:
        return 0
    return sum(float(l.rsplit(" ", 1)[1]) for l in said.decode().splitlines()
               if l.split("{")[0].split(" ")[0] == name)


def said_of(name):
    """The node's figure `name`, or None where the node does not say."""
    status, said = call("GET", "/metrics", timeout=5, base=METRICS)
    got = [float(l.rsplit(" ", 1)[1]) for l in said.decode().splitlines()
           if l.split("{")[0].split(" ")[0] == name] if status == 200 else []
    return int(sum(got)) if got else None


def waiting_rows():
    """The rows waiting to be saved, or None where the node does not say."""
    return said_of("vellev_unflushed_rows")


def all_saved(seconds=300):
    """Wait until the node says, twice in a row, that no row waits to be saved
    and no tenant has a flush or a merge due: a merge can outlast the flush."""
    began, rows, unsettled, quiet = time.time(), None, None, 0
    while time.time() - began < seconds and running():
        rows, unsettled = waiting_rows(), said_of("vellev_tenants_unsettled")
        quiet = quiet + 1 if rows == 0 and unsettled == 0 else 0
        if quiet == 2:
            return
        time.sleep(1)
    sys.exit(f"STATE NOT MADE: {rows} published rows unflushed, {unsettled} tenants unsettled")


def last_log_lines(count=40):
    """The end of the node's log, the probe's own lines left out."""
    got = subprocess.run(["docker", "logs", "node"], capture_output=True, text=True)
    lines = [l for l in (got.stdout + "\n" + got.stderr).splitlines() if l and not l.startswith("PROBE ")]
    return "\n".join(lines[-count:])


def create(image, gb, database, *env):
    sh("docker", "rm", "-f", "node", check=False)
    sh("docker", "create", "--name", "node", "--network", "prove", f"--memory={gb}g", f"--memory-swap={gb}g",
       "--cpus=3", "-p", "127.0.0.1:58152:8080", "-p", "127.0.0.1:58153:9464",
       "-v", "data:/data", "-v", "models:/var/lib/vellev/models",
       "-e", f"VELLEV_DATABASE_URL=postgres://vellev:vellev@pg:5432/{database}",
       "-e", "VELLEV_STORE=file:///data/store", "-e", "VELLEV_CACHE_DIR=/data/cache",
       "-e", "VELLEV_API_KEYS=dev-key", "-e", "VELLEV_MEMORY_MB=512",
       "-e", "VELLEV_EMBEDDING_URLS=http://embed:8000", "-e", "VELLEV_METRICS_LISTEN=0.0.0.0:9464",
       *[a for e in env for a in ("-e", e)], image)


def inspect(what):
    return sh("docker", "inspect", "-f", what, "node").strip()


def running():
    return inspect("{{.State.Running}}") == "true"


def killed_for_memory():
    return inspect("{{.State.OOMKilled}}") == "true"


class Sampler:
    """The node's anonymous memory, read from its cgroup on the host, often."""

    def __init__(self):
        self.peak, self.done = 0, threading.Event()
        ident = inspect("{{.Id}}")
        self.path = f"/sys/fs/cgroup/system.slice/docker-{ident}.scope/memory.stat"
        self.read = 0
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        while not self.done.is_set():
            try:
                with open(self.path) as f:
                    for line in f:
                        if line.startswith("anon "):
                            self.peak = max(self.peak, int(line.split()[1]))
                            self.read += 1
            except OSError:
                pass
            self.done.wait(0.02)

    def stop(self):
        self.done.set()
        self.thread.join()
        return self.peak >> 20


def start():
    sh("docker", "start", "node")
    return Sampler()


def ready(seconds=300):
    began = time.time()
    while time.time() - began < seconds:
        if call("GET", "/health/ready", timeout=5)[0] == 200:
            return True
        if not running():
            return False
        time.sleep(0.1)
    return False


def inside(command):
    return sh("docker", "run", "--rm", "-u", "0", "-v", "data:/data", "-v", "snap:/snap",
              "--entrypoint", "sh", FILLER, "-c", command)


def sql(said, database="postgres"):
    return sh("docker", "exec", "pg", "psql", "-q", "-t", "-v", "ON_ERROR_STOP=1", "-U", "vellev", "-d", database, "-c", said)


def files(kind):
    return int(inside(f"find /data/store -path '*/{kind}/*' -type f | wc -l").strip())


def fill():
    """The saved state; the rows acknowledged in it and the MiB left unflushed."""
    for volume in ("data", "snap", "models"):
        sh("docker", "volume", "create", volume)
    sh("docker", "run", "--rm", "-u", "0", "-v", "data:/data", "-v", "models:/models",
       "--entrypoint", "chown", FILLER, "10001:10001", "/data", "/models")
    sql("create database base")
    create(FILLER, 4, "base", f"VELLEV_FLUSH_ROWS={PUBLISHED_FLUSH_WRITES * ROWS_A_WRITE}")
    sampler = start()
    assert ready(), sh("docker", "logs", "--tail", "40", "node")
    assert call("PUT", "/v1/tenants/t0")[0] < 300
    schema = {"name": "docs", "properties": [{"name": "body", "data_type": "text", "searchable": True}],
              "embedding": {"provider": "http", "url": "http://embed:8000", "model": "fake", "dimensions": 1536, "properties": ["body"]}}
    assert call("PUT", "/v1/tenants/t0/collections/docs", json.dumps(schema).encode())[0] < 300
    next_at, taken, tries = 0, 0, 0
    try:
        while taken < PUBLISHED_WRITES and tries < 100:
            tries += 1
            status, said = call("POST", "/v1/tenants/t0/changes", changes(next_at, ROWS_A_WRITE))
            if status == 200:
                taken, next_at = taken + 1, next_at + ROWS_A_WRITE
                if taken % PUBLISHED_FLUSH_WRITES == 0:
                    all_saved()
            else:
                print(f"FILL publishing: {status} {said[:200]}", flush=True)
            time.sleep(8)
        assert taken == PUBLISHED_WRITES, f"STATE NOT MADE: only {taken} writes published"
        time.sleep(30)
        all_saved()
    finally:
        print(f"FILL publishing: peak anon {sampler.stop()} MiB, {taken} writes taken", flush=True)
    sh("docker", "stop", "-t", "60", "node")
    print(f"FILL published on 4 GiB: {taken * ROWS_A_WRITE} rows, {files('segment')} segment files", flush=True)

    inside("find /data/store -type d -name segment -exec chmod 555 {} +")
    create(FILLER, 4, "base", f"VELLEV_UNFLUSHED_MB={FILL_BOUND_MIB}", f"VELLEV_FLUSH_ROWS={FILL_FLUSH_ROWS}",
           f"VELLEV_TENANT_MEMORY_PERCENT={FILL_TENANT_PERCENT}")
    sampler = start()
    assert ready(), sh("docker", "logs", "--tail", "40", "node")
    logs_before, refused, waiting, unflushed, held = files("log"), 0, 0, 0, None
    while waiting < len(WRITES) and refused < 10 and running():
        rows_now = WRITES[waiting]
        status, said = call("POST", "/v1/tenants/t0/changes", changes(next_at, rows_now))
        if status == 200:
            refused, waiting, next_at = 0, waiting + 1, next_at + rows_now
            # No flush is due (FILL_FLUSH_ROWS); the most it has said is kept
            # all the same.
            unflushed = max(unflushed, int(gauge("vellev_unflushed_bytes")) >> 20)
            held = waiting_rows()
            if waiting <= 4 or waiting == len(WRITES):
                print(f"FILL after write {waiting}: {held} rows unflushed, most said {unflushed} MiB", flush=True)
        else:
            refused += 1
            print(f"FILL refused: {status} {said[:200]}", flush=True)
            time.sleep(3)
    print(f"FILL backlog: {waiting} writes left unflushed, {files('log') - logs_before} new logs, "
          f"unflushed {unflushed} MiB, peak anon {sampler.stop()} MiB, killed while filling {not running()}", flush=True)
    assert running() and not killed_for_memory(), "STATE NOT MADE: the filling node was killed"
    assert waiting == len(WRITES), f"STATE NOT MADE: {waiting} of {len(WRITES)} writes left"
    assert held == sum(WRITES), f"STATE NOT MADE: {held} rows unflushed where {sum(WRITES)} were written"
    sh("docker", "kill", "node")
    inside("find /data/store -type d -name segment -exec chmod 755 {} +")
    inside("cp -a /data/. /snap/")
    sql("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'base'")
    sql("create database snap_db template base")
    # Past the lease the filling node held as it was killed.
    time.sleep(35)
    return next_at, unflushed


def restore():
    sh("docker", "rm", "-f", "node", check=False)
    inside("find /data -mindepth 1 -delete && cp -a /snap/. /data/ && rm -f /data/cache/warm-tenants.json")
    sql("drop database base with (force)")
    sql("create database base template snap_db")
    subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", shell=True, check=True)


def read():
    return call("POST", "/v1/tenants/t0/collections/docs/list", b'{"limit":1}', 150)


def rows():
    status, said = call("POST", "/v1/tenants/t0/collections/docs/count", b"{}", 300)
    if status != 200:
        print(f"  count: {status} {said[:200]}", flush=True)
        return None
    return json.loads(said)["count"]


def judge(expected, found):
    """The row check: every acknowledged row, and no other, is there."""
    return "rows-match" if found == expected else "ROWS-DIFFER" if found is not None else "ROWS-UNKNOWN"


def probed():
    """The node's PROBE lines, as it wrote them and as fields."""
    got = subprocess.run(["docker", "logs", "node"], capture_output=True, text=True, check=True)
    lines = [l for l in (got.stdout + "\n" + got.stderr).splitlines() if l.startswith("PROBE ")]
    return lines, [dict(p.split("=", 1) for p in l.split()[1:] if "=" in p) for l in lines]


def mib(value):
    return str(int(value) >> 20) if value.isdigit() else "?"


def one_run(number, step, arm, acknowledged, reached):
    restore()
    image = f"vellev:{step}-plain" if arm == "unpatched" else f"vellev:{step}"
    env = ["_RJEM_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0"] if arm == "decay" else []
    create(image, 2, "base", *env)
    sampler = start()
    came = ready()
    asked, status, tries = time.time(), None, []
    while came and time.time() - asked < 240 and running():
        at = time.time()
        status, said = read()
        tries.append(f"{status}/{time.time() - at:.1f}s")
        if status == 200:
            break
        print(f"  read {status} {said[:200]}", flush=True)
        time.sleep(5)
    answered = round(time.time() - asked, 1) if status == 200 else None
    until = time.time() + 15
    while time.time() < until and running():
        time.sleep(1)
    died, oom = not running(), killed_for_memory()
    peak = sampler.stop()
    assert sampler.read, f"no memory was sampled from {sampler.path}"
    # Before the count, so that no sample of it is among the node's figures.
    lines, fields = probed()
    invalid = None
    if not died and not came:
        invalid = "never became ready"
    elif not died and status != 200:
        invalid = f"never answered 200, last status {status}"
    # After the peak is read, so that counting is not in it.
    counted = not died and invalid is None
    found = rows() if counted else None
    died_counting = False
    if counted:
        if found is None:
            # Docker may say a dying node is running for a moment yet.
            time.sleep(5)
        gone = not running()
    if not died:
        # A node that has died cannot be killed: that must not end the script.
        sh("docker", "kill", "node", check=False)
    if counted:
        # Asked again: it may have been killed for memory as it was looked at.
        oom = killed_for_memory()
        died_counting = gone or oom
    if died:
        state = "KILLED"
    elif invalid:
        state = f"INVALID ({invalid})"
    else:
        state = "DIED-WHILE-COUNTING" if died_counting else "survived"

    for line in lines:
        print(f"LOG run={number} step={step} arm={arm} {line}")
    opened = next((f for f in fields if "opt.dirty_decay_ms" in f), {})
    decay = (opened.get("opt.dirty_decay_ms", "?"), opened.get("opt.muzzy_decay_ms", "?"))
    held = [f for f in fields if f.get("anon", "").isdigit()]
    top = max(held, key=lambda f: int(f["anon"]), default=None)
    node = "node_at_its_peak=-" if top is None else (
        f"node_at={top['at']} " + " ".join(f"node_{k}={mib(top.get(k, '?'))}MiB" for k in FIELDS))
    marks = {}
    for f in fields:
        if "at" in f and f["at"] != "sample":
            marks[f["at"]] = marks.get(f["at"], 0) + 1
    void = " VOID-ARM-decay-not-0-and-0" if arm == "decay" and decay != ("0", "0") else ""
    line = (f"RESULT job={JOB} try={TRY} run={number}of{len(RUNS)} size_asked={SIZE} size_reached={reached} "
            f"step={step} commit={os.environ.get(step.upper(), '?')} arm={arm} "
            f"{state} oom_killed={oom} ready={came} answered_after={answered}s "
            f"read_tries={','.join(tries) or '-'} peak_anon={peak}MiB spare={2048 - peak}MiB "
            f"{judge(acknowledged, found)} decay_ms={decay[0]}/{decay[1]} {node} "
            f"marks={','.join(f'{k}:{v}' for k, v in sorted(marks.items())) or '-'}{void}")
    print(line, flush=True)
    return {"step": step, "arm": arm, "died": died, "survived": not died and invalid is None,
            "state": state, "rows": judge(acknowledged, found),
            "line": line, "fields": fields, "marks": marks}


def missing_of(run):
    """What the trial expects to come out of a patched run and did not."""
    missing = []
    opened = [f for f in run["fields"] if "opt.dirty_decay_ms" in f]
    if not opened or "?" in (opened[0].get("opt.dirty_decay_ms"), opened[0].get("opt.muzzy_decay_ms", "?")):
        missing.append("startup line with both decay options")
    least = {"walk-end": 1, "segments-loaded": 1, "walk-decoded": len(WRITES), "applied": len(WRITES)}
    if run["step"] == S2:
        least["apply-decoded"] = len(WRITES)
    for mark, count in least.items():
        if run["marks"].get(mark, 0) < count:
            missing.append(f"mark {mark}: {run['marks'].get(mark, 0)} of at least {count}")
    held = [f for f in run["fields"] if "at" in f]
    if not any(f["at"] == "sample" for f in held):
        missing.append("20 ms samples")
    unread = sorted({k for f in held for k in FIELDS if not f.get(k, "").isdigit()})
    if unread:
        missing.append("missing or unreadable: " + ",".join(unread))
    return missing


def trial_gate(results):
    """Say whether the trial passed, and give its exit code. A node KILLED is a
    result, and its row result is not judged."""
    wrong = []
    for r in results:
        if r["state"].startswith("INVALID") or r["state"] == "DIED-WHILE-COUNTING":
            wrong.append(f"TRIAL WRONG {r['step']}: {r['state']}")
        elif r["state"] == "survived" and r["rows"] != "rows-match":
            wrong.append(f"TRIAL WRONG {r['step']}: {r['rows']}")
    wrong += [f"TRIAL MISSING {r['step']}: {m}" for r in results for m in missing_of(r)]
    for line in wrong:
        print(line, flush=True)
    print(f"TRIAL {'FAILED' if wrong else 'PASSED'}", flush=True)
    return 1 if wrong else 0


def main():
    try:
        acknowledged, reached = fill()
        # Within a twentieth either way: otherwise another state, and not made.
        assert SIZE * 19 // 20 <= reached <= SIZE * 21 // 20, \
            f"STATE NOT MADE: {reached} MiB unflushed where {SIZE} were asked"
    except BaseException:
        print(f"FILL state not made; the node's last log lines:\n{last_log_lines()}", flush=True)
        raise
    print(f"STATE OK: size asked {SIZE} MiB, reached {reached} MiB, job {JOB}, try {TRY}, {acknowledged} rows acknowledged, "
          f"order {','.join(f'{s}:{a}' for s, a in RUNS)}", flush=True)
    results = [one_run(n, step, arm, acknowledged, reached) for n, (step, arm) in enumerate(RUNS, 1)]
    print("\n".join(r["line"] for r in results), flush=True)
    # The plan's kill rule: whoever watches cancels the run and says so.
    by = {(r["step"], r["arm"]): r for r in results}
    for (step, arm), run in by.items():
        if step == S2 and run["died"] and (S1, arm) in by and by[(S1, arm)]["survived"]:
            print(f"RESULT ALARM step 2 killed where step 1 survived: job={JOB} try={TRY} arm={arm}", flush=True)
    if JOB == "trial":
        sys.exit(trial_gate(results))


if __name__ == "__main__":
    main()
