"""load.py against a stand-in node on localhost, with a stand-in `docker` on
its path: the pause, the large batches, what is recorded for judge.py, and the
row check over rows of two sizes. No containers."""
import json, os, stat, subprocess, sys, tempfile, threading, time, unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import judge

HELD = {}  # tenant: {id: row}
LOCK = threading.Lock()
THROTTLE = {"windows": [], "tenants_refused": {}}


class Node(BaseHTTPRequestHandler):
    """The node's API and metrics, and the proxy's control, in one."""
    protocol_version = "HTTP/1.0"

    def log_message(self, *_):
        pass

    def reply(self, status, body=b"{}"):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.reply(200, b"vellev_unflushed_rows 7\nvellev_allocator_allocated_bytes 1000\n"
                        b"vellev_writes_held_for_memory_total 0\n")

    def do_PUT(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        self.reply(200)

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        path, _, query = self.path.partition("?")
        if path == "/throttle":
            now = time.time()
            THROTTLE["windows"].append([now, now + float(query.partition("=")[2])])
            return self.reply(200)
        tenant, what = path.split("/")[3], path.split("/")[-1]
        if what == "hybrid":
            return self.reply(200)
        if what == "list":
            after = json.loads(body).get("after")
            with LOCK:
                ids = sorted(i for i in HELD.get(tenant, {}) if after is None or i > after)
                page = [HELD[tenant][i] for i in ids[:1000]]
            answer = {"objects": page, "next": ids[999] if len(ids) > 1000 else None}
            return self.reply(200, json.dumps(answer).encode())
        changes = json.loads(body)["changes"]
        if tenant == "emb":
            time.sleep(6)  # a slow embedding
        # A large batch sent under the throttle is held until it ends.
        if len(changes) > 100 and THROTTLE["windows"]:
            off = THROTTLE["windows"][-1][1]
            with LOCK:
                THROTTLE["tenants_refused"].setdefault(tenant, time.time())
            time.sleep(max(0, off - time.time()))
        with LOCK:
            rows = HELD.setdefault(tenant, {})
            for change in changes:
                if change["op"] == "delete":
                    rows.pop(change["id"], None)
                else:
                    rows[change["id"]] = {"id": change["id"], "properties": change["properties"],
                                          # The node embeds where no vector is sent.
                                          "vector_base64": change.get("vector", "AAAAAA==")}
        self.reply(200)


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 512


class Load(unittest.TestCase):
    def test_a_throttled_load_records_what_is_judged_and_its_rows_check(self):
        server = Server(("127.0.0.1", 0), Node)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        base = "http://127.0.0.1:%d" % server.server_port
        with tempfile.TemporaryDirectory() as scratch:
            docker = os.path.join(scratch, "docker")
            with open(docker, "w") as f:
                f.write('#!/bin/sh\ncase "$3" in *Pid*) echo %d;; *) echo true;; esac\n' % os.getpid())
            os.chmod(docker, os.stat(docker).st_mode | stat.S_IXUSR)
            env = dict(os.environ, PATH=scratch + os.pathsep + os.environ["PATH"])
            out = os.path.join(scratch, "run.json")

            def load(mode, seconds, *more):
                return subprocess.run(
                    [sys.executable, "-I", os.path.join(HERE, "load.py"), mode, base, base, str(seconds), "node",
                     out, *more], env=env, capture_output=True, text=True, timeout=300)

            got = load("throttle", 35, base, "8", "1")
            self.assertEqual(got.returncode, 0, got.stdout[-2000:] + got.stderr[-2000:])
            with open(out) as f:
                data = json.load(f)
            with open(out.removesuffix(".json") + ".sum.json") as f:
                summary = json.load(f)

            on, off = THROTTLE["windows"][0]
            tenants = judge.TENANTS
            self.assertEqual(sorted(data["large"]), sorted(tenants))
            for name in tenants:
                self.assertGreaterEqual(data["large"][name]["sent"], on)
                self.assertEqual([status for _, status in data["large"][name]["answers"]], [200])
                self.assertEqual([count for _, count in data["acked"][name]].count(300), 1)
                self.assertLess(data["acked_before"][name], on)
            # Nothing is acknowledged in the pause or under the throttle.
            self.assertGreaterEqual(on - max(data["acked_before"].values()), 5)
            self.assertLess(on - min(data["acked_before"].values()), 9)
            fast = [f for f in data["fine"] if f["fast"]]
            self.assertGreater(len(fast), 50)
            self.assertEqual((fast[0]["allocated"], fast[0]["unflushed_rows"]), (1000, 7))
            self.assertEqual(summary["readings"], len(fast))
            self.assertEqual(data["samples"][0]["writes_held_for_memory_total"], 0)

            taken = judge.readings(data, THROTTLE, summary, "change")
            self.assertEqual((taken["reading"], taken["retry"]), (0, 0), taken)

            for mode, wanted, said in (("verify", 0, "missing 0 wrong 0 "), ("drop", 0, "drop "),
                                       ("verify", 1, "missing 1 wrong 0 "), ("alter", 0, "alter "),
                                       ("verify", 1, "missing 1 wrong 1 ")):
                got = load(mode, 0)
                self.assertEqual(got.returncode, wanted, got.stdout[-2000:] + got.stderr[-2000:])
                self.assertIn(said, got.stdout)


if __name__ == "__main__":
    unittest.main()
