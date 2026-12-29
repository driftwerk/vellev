"""A stand-in embedding server (TEI's /embed): each text gets one of many vectors,
picked by a hash of the text. share.py imports the same rule to know which."""
import hashlib
import json
import random
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DIMS, VARIETY = 1536, 10_000
TEXT_CHARS = 940


def values(i):
    """Vector `i`: multiples of 1/256, so that they are exact as f32s."""
    rng = random.Random(i)
    return [(rng.getrandbits(8) - 128) / 256 for _ in range(DIMS)]


def index_of(text):
    return int.from_bytes(hashlib.sha256(text.encode()).digest()[:8], "big") % VARIETY


def the_text(said):
    """The row's text within what was sent, which starts "row "."""
    at = said.find("row ")
    return said[at:at + TEXT_CHARS] if at >= 0 else said


@lru_cache(maxsize=None)
def as_json(i):
    return json.dumps(values(i))


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        inputs = json.loads(self.rfile.read(int(self.headers["content-length"])))["inputs"]
        body = ("[" + ",".join(as_json(index_of(the_text(said))) for said in inputs) + "]").encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
