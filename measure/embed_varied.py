"""A stand-in embedding server whose vectors differ by input, so that stored
vectors do not compress as one repeated vector would. DW-1214 scratch."""
import hashlib, json, random
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def vector(text):
    rng = random.Random(hashlib.sha256(text.encode()).digest())
    return [round(rng.random() - 0.5, 6) for _ in range(1536)]


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        asked = json.loads(self.rfile.read(int(self.headers["content-length"])))["inputs"]
        body = json.dumps([vector(t) for t in asked]).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
