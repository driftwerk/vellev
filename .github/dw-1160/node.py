"""DW-1160: start and stop one vellev node with production's limits, and read its log and metrics."""
import http.client, json, re, subprocess, time

from common import *


def start(image, **more):
    env = {
        "VELLEV_LISTEN": "0.0.0.0:8080", "VELLEV_ADVERTISE_URL": "http://vellev:8080",
        "VELLEV_DATABASE_URL": f"postgres://vellev:vellev@{Now.pg}:5432/vellev", "VELLEV_API_KEYS": KEY,
        "VELLEV_STORE": "s3://vellev-data", "VELLEV_BACKUP_STORE": "s3://vellev-backups",
        "AWS_ENDPOINT": f"http://{Now.store}:9090", "AWS_ALLOW_HTTP": "true", "AWS_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": "made-up", "AWS_SECRET_ACCESS_KEY": "made-up",
        "VELLEV_DATABASE_CONNECTIONS": "8", "VELLEV_LOCAL_MODELS": "1",
        "VELLEV_MODEL_DIR": "/var/lib/vellev/models", "VELLEV_CACHE_DIR": "/var/lib/vellev/cache",
        "VELLEV_CACHE_MAX": "64GiB", "VELLEV_MEMORY_MB": "512", "VELLEV_STOP_DELAY_SECS": "5",
        "VELLEV_DRAIN_SECS": "20", "VELLEV_METRICS_LISTEN": "0.0.0.0:9464", "RUST_LOG": "info",
        # A scheduled backup would fall at a random moment of a run: the runs ask for their own.
        "VELLEV_BACKUPS_SCHEDULED": "false", **more,
    }
    sh("docker", "run", "-d", "--name", Now.node, "--network", Now.net, "--network-alias", "vellev",
       "--memory", f"{LIMIT_MIB}m", "--memory-swap", f"{LIMIT_MIB}m", "--cpus", "3", "--stop-timeout", "60",
       "-p", "127.0.0.1::8080", "-p", "127.0.0.1::9464",
       "-v", f"{Now.cache}:/var/lib/vellev/cache", "-v", f"{MODELS}:/var/lib/vellev/models",
       *[x for k, v in env.items() for x in ("-e", f"{k}={v}")], image, "serve")
    time.sleep(2)
    if not running():
        say(sh("docker", "logs", "--tail", "60", Now.node, check=False))
        raise RuntimeError(f"exited at once: {image}")
    port = int(sh("docker", "port", Now.node, "8080").rsplit(":", 1)[1])
    began = time.time()
    while time.time() - began < 180:
        try:
            if ask(port, "GET", "/health/ready", raw=True)[0] == 200:
                say(f"ready after {time.time() - began:.1f}s: {image}")
                return port
        except (OSError, http.client.HTTPException):
            pass
        if not running():
            break
        time.sleep(0.5)
    say(sh("docker", "logs", "--tail", "60", Now.node, check=False))
    raise RuntimeError(f"not ready: {image}")


def metrics_port():
    return int(sh("docker", "port", Now.node, "9464").rsplit(":", 1)[1])


def bad_lines(text):
    """The log's errors and panics."""
    bad = []
    for line in text.splitlines():
        try:
            level = json.loads(line).get("level")
        except (ValueError, AttributeError):
            level = None
        if level == "ERROR" or "panicked" in line:
            bad.append(line)
    return bad


def running():
    return sh("docker", "inspect", "-f", "{{.State.Running}}", Now.node) == "true"


def stop(kill=False):
    sh("docker", "kill" if kill else "stop", Now.node)
    log = subprocess.run(["docker", "logs", Now.node], capture_output=True, text=True)
    state = json.loads(sh("docker", "inspect", "-f", "{{json .State}}", Now.node))
    sh("docker", "rm", Now.node)
    text = log.stdout + log.stderr
    with open(Now.out.replace(".txt", ".node.log"), "a") as f:
        f.write(f"\n===== node stopped, kill={kill}, exit={state['ExitCode']} =====\n{text}")
    bad = bad_lines(text)
    warnings = sum('"level":"WARN"' in line for line in text.splitlines())
    say(f"node stopped (kill={kill}): exit={state['ExitCode']} oom={state['OOMKilled']} "
        f"log lines={len(text.splitlines())} errors={len(bad)} warnings={warnings}")
    for line in bad[:5]:
        say("   ", line[:300])
    if not text.strip():
        raise NoResult("the node's log is empty: errors could not be looked for")
    return state, bad


def metrics(port):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        conn.request("GET", "/metrics")
        return conn.getresponse().read().decode()
    except (OSError, http.client.HTTPException):
        return ""
    finally:
        conn.close()


def merges(text):
    found = re.findall(r"^vellev_merges_ended_total(\{[^}]*\})? ([0-9.e+]+)$", text, re.M)
    return {re.sub(r'[{}"]|[a-z_]+=', "", labels) or "all": int(float(n)) for labels, n in found if float(n)}
