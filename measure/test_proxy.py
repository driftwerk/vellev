"""The proxy against a stand-in store that checks each signature: 503s reach
log puts and nothing else, and what passes still verifies. No containers."""
import http.client, json, os, socket, sys, threading, unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import proxy, s3sig

SEEN = []


class Store(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def handle_one(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        good = s3sig.verify(self.command, self.path, dict(self.headers.items()), body)
        SEEN.append((self.command, self.path, good, body))
        reply = b"held"
        self.send_response(200 if good else 403)
        self.send_header("Content-Length", "1234" if self.command == "HEAD" else str(len(reply)))
        self.send_header("ETag", '"e"')
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(reply)

    do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = handle_one


LOG = "/bkt/t1/0/log/00000000000000000001-00000000000000000001-ab.log"
OTHERS = [
    ("PUT", "/bkt/t1/0/segment/1-1-ab.segment", ""),
    ("PUT", "/bkt/t1/0/manifest/1-1-ab.manifest", ""),
    ("PUT", "/bkt/t1/0/index/1-1-ab.index", ""),
    ("PUT", "/bkt/log/0/segment/1-1-ab.segment", ""),  # a tenant called log
    ("PUT", "/bkt/t1/0/log/not-a-log.manifest", ""),
    ("GET", LOG, ""),
    ("HEAD", LOG, ""),
    ("DELETE", LOG, ""),
    ("GET", "/bkt", "list-type=2&prefix=t1%2F0%2Flog%2F"),
    ("POST", "/bkt", "delete="),
]


class Through(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.store = ThreadingHTTPServer(("127.0.0.1", 0), Store)
        threading.Thread(target=cls.store.serve_forever, daemon=True).start()
        cls.proxy, cls.control = proxy.serve(("127.0.0.1", 0), ("127.0.0.1", 0),
                                             "127.0.0.1:%d" % cls.store.server_port)

    def setUp(self):
        SEEN.clear()
        self.ask("POST", "/reset")
        self.conn = http.client.HTTPConnection("127.0.0.1", self.proxy.server_port, timeout=10)

    def ask(self, method, path):
        conn = http.client.HTTPConnection("127.0.0.1", self.control.server_port, timeout=10)
        conn.request(method, path)
        return json.loads(conn.getresponse().read())

    def send(self, method, path, query="", body=b""):
        # The host the node would sign: the proxy's name, not the store's.
        headers = s3sig.sign(method, "proxy:9000", path, query, body)
        self.conn.putrequest(method, path + ("?" + query if query else ""), skip_host=True,
                             skip_accept_encoding=True)
        for name, value in headers.items():
            self.conn.putheader(name, value)
        self.conn.putheader("Content-Length", str(len(body)))
        self.conn.endheaders(body or None)
        got = self.conn.getresponse()
        return got.status, got.read(), got.getheader("Content-Length")

    def test_stand_in_refuses_a_bad_signature(self):
        headers = s3sig.sign("PUT", "proxy:9000", LOG, "", b"x")
        self.assertTrue(s3sig.verify("PUT", LOG, headers, b"x"))
        self.assertFalse(s3sig.verify("PUT", LOG, dict(headers, host="minio:9000"), b"x"))
        self.assertFalse(s3sig.verify("PUT", LOG, headers, b"y"))

    def test_only_log_puts_are_refused_and_the_rest_verify(self):
        self.ask("POST", "/throttle?seconds=30")
        for method, path, query in OTHERS:
            body = b"abc" * 1000 if method in ("PUT", "POST") else b""
            status, reply, length = self.send(method, path, query, body)
            self.assertEqual(status, 200, (method, path, query))
            if method == "HEAD":
                self.assertEqual(length, "1234")
        self.assertEqual(len(SEEN), len(OTHERS))
        self.assertTrue(all(good for _, _, good, _ in SEEN), SEEN)
        for method, query in (("PUT", ""), ("POST", "uploads="), ("PUT", "partNumber=1&uploadId=u")):
            status, reply, _ = self.send(method, LOG, query, b"z" * 100000)
            self.assertEqual(status, 503, (method, query))
            self.assertIn(b"SlowDown", reply)
        self.assertEqual(len(SEEN), len(OTHERS), "a refused put reached the store")
        stats = self.ask("GET", "/stats")
        self.assertEqual((stats["refused_log"], stats["refused_other"]), (3, 0))

    def test_a_refused_key_that_later_lands_is_counted_with_its_refusals(self):
        self.ask("POST", "/throttle?seconds=30")
        for _ in range(5):
            self.assertEqual(self.send("PUT", LOG, body=b"q")[0], 503)
        self.ask("POST", "/throttle?seconds=0")
        self.assertEqual(self.send("PUT", LOG, body=b"q")[0], 200)
        stats = self.ask("GET", "/stats")
        self.assertEqual(stats["landed_after_refusals"], [5])
        self.assertEqual(stats["refused_never_landed"], 0)
        self.assertEqual(SEEN[-1][3], b"q")

    def test_a_502_of_the_proxys_to_anything_but_a_log_put_is_counted(self):
        with socket.socket() as taken:
            taken.bind(("127.0.0.1", 0))
            nobody = "127.0.0.1:%d" % taken.getsockname()[1]
        self.addCleanup(setattr, proxy, "UPSTREAM", proxy.UPSTREAM)
        proxy.UPSTREAM = nobody
        self.assertEqual(self.send("PUT", LOG, body=b"q")[0], 502)
        self.assertEqual(self.ask("GET", "/stats")["refused_other"], 0)
        self.assertEqual(self.send("GET", LOG)[0], 502)
        stats = self.ask("GET", "/stats")
        self.assertEqual((stats["refused_other"], stats["upstream_errors"]), (1, 2))

    def test_an_upload_dropped_midway_is_closed_and_neither_passed_on_nor_counted(self):
        for target in (LOG, "/bkt/t1/0/segment/1-1-ab.segment"):
            with socket.create_connection(("127.0.0.1", self.proxy.server_port), timeout=10) as client:
                client.sendall(f"PUT {target} HTTP/1.1\r\nHost: proxy:9000\r\nContent-Length: 100\r\n\r\nshort".encode())
                client.shutdown(socket.SHUT_WR)
                self.assertEqual(client.recv(1000), b"", target)
        self.assertEqual(SEEN, [])
        stats = self.ask("GET", "/stats")
        self.assertEqual((stats["upstream_errors"], stats["refused_other"], stats["passed"]), (0, 0, {}))

    def test_each_refused_tenant_is_recorded_with_its_first_refusal(self):
        self.ask("POST", "/throttle?seconds=30")
        self.send("PUT", LOG, body=b"q")
        first = self.ask("GET", "/stats")["tenants_refused"]
        self.assertEqual(list(first), ["t1"])
        self.send("PUT", LOG, body=b"q")
        self.send("PUT", LOG.replace("/t1/", "/t2/"), body=b"q")
        then = self.ask("GET", "/stats")["tenants_refused"]
        self.assertEqual((sorted(then), then["t1"]), (["t1", "t2"], first["t1"]))
        self.assertLessEqual(then["t1"], then["t2"])

    def test_nothing_is_refused_without_a_throttle(self):
        self.assertEqual(self.send("PUT", LOG, body=b"q")[0], 200)
        self.assertEqual(self.ask("GET", "/stats")["refused_log"], 0)


if __name__ == "__main__":
    unittest.main()
