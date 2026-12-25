"""A stand-in embedding server (TEI's /embed). DW-1214 scratch, from DW-1052's."""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

VECTOR = json.dumps([round(((i * 37) % 101) / 101 - 0.5, 6) for i in range(1536)])


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        count = len(json.loads(self.rfile.read(int(self.headers["content-length"])))["inputs"])
        body = ("[" + ",".join([VECTOR] * count) + "]").encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
