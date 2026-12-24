"""A stand-in embedding server (TEI's /embed), with a gate: GET /hold, /release, /state."""
import json, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

VECTOR = json.dumps([round(((i * 37) % 101) / 101 - 0.5, 6) for i in range(1536)])
gate = threading.Event(); gate.set()
waiting = 0
seen = 0
lock = threading.Lock()

class Handler(BaseHTTPRequestHandler):
    def answer(self, body):
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/hold": gate.clear()
        if self.path == "/release": gate.set()
        self.answer(json.dumps({"waiting": waiting, "seen": seen}).encode())

    def do_POST(self):
        global waiting, seen
        n = len(json.loads(self.rfile.read(int(self.headers["content-length"])))["inputs"])
        with lock: waiting += 1; seen += 1
        gate.wait()
        with lock: waiting -= 1
        self.answer(("[" + ",".join([VECTOR] * n) + "]").encode())

    def log_message(self, *args): pass

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
