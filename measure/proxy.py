"""An S3 proxy that can answer 503 to log puts, and passes everything else.

proxy.py LISTEN_PORT CONTROL_PORT UPSTREAM_HOST:PORT

The request goes on as it came: method, target, every header (Host among
them, which the signature covers) and body. Control, on its own port:
POST /throttle?seconds=N, POST /reset, GET /stats.
"""
import collections, http.client, json, re, sys, threading, time, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# A log file: /bucket/tenant/partition/log/NAME.log
LOG = re.compile(r"^/[^/]+/[^/]+/[^/]+/log/[^/]+\.log$")
HOP = {"connection", "keep-alive", "transfer-encoding"}
SLOW_DOWN = (b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>SlowDown</Code>'
             b'<Message>Please reduce your request rate.</Message></Error>')


def is_log_put(method, target):
    """A put of a log file, or a step of putting one up in parts."""
    return method in ("PUT", "POST") and LOG.match(urllib.parse.unquote(target.partition("?")[0])) is not None


class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        with self.lock:
            self.until = 0.0
            self.windows = []  # [on, off asked]
            self.refused_log = 0
            self.refused_other = 0  # 502s and 503s of our own to other than log puts: must stay 0
            self.first_refused = self.last_refused = None
            self.tenants_refused = {}  # tenant: when a log put of its was first refused
            self.passed = collections.Counter()
            self.by_key = collections.Counter()  # refusals of a key not yet landed
            self.landed = []  # refusals a key met before a put of it passed
            self.upstream_errors = 0

    def throttle(self, seconds):
        with self.lock:
            now = time.time()
            self.until = now + seconds
            self.windows.append([now, self.until])

    def refuses(self, method, target):
        with self.lock:
            now = time.time()
            if now >= self.until or not is_log_put(method, target):
                return False
            self.refused_log += 1
            self.by_key[target.partition("?")[0]] += 1
            self.first_refused = self.first_refused or now
            self.last_refused = now
            # /bucket/tenant/partition/log/NAME.log
            self.tenants_refused.setdefault(urllib.parse.unquote(target).split("/")[2], now)
            return True

    def passed_on(self, method, target, status):
        with self.lock:
            log = is_log_put(method, target)
            self.passed["log_put" if log else method] += 1
            key = target.partition("?")[0]
            if log and method == "PUT" and status < 300 and key in self.by_key:
                self.landed.append(self.by_key.pop(key))

    def stats(self):
        with self.lock:
            return {"windows": self.windows, "refused_log": self.refused_log, "refused_other": self.refused_other,
                    "first_refused": self.first_refused, "last_refused": self.last_refused,
                    "tenants_refused": self.tenants_refused,
                    "passed": dict(self.passed), "landed_after_refusals": self.landed,
                    "refused_never_landed": len(self.by_key), "upstream_errors": self.upstream_errors,
                    "now": time.time()}


STATE = State()
UPSTREAM = None


class Proxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    upstream = None

    def log_message(self, *_):
        pass

    def answer(self, status, headers, body, length=None):
        self.send_response_only(status)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body) if length is None else length))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def own(self, status, headers, body):
        """An answer of the proxy's own making, not the store's."""
        if status in (502, 503) and not is_log_put(self.command, self.path):
            with STATE.lock:
                STATE.refused_other += 1
        self.answer(status, headers, body)

    def forward(self, body):
        """Send the request on as it came; one more try on a kept connection
        that the store had closed."""
        for again in (True, False):
            fresh = self.upstream is None
            if fresh:
                self.upstream = http.client.HTTPConnection(UPSTREAM, timeout=120)
            try:
                self.upstream.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
                for name, value in self.headers.items():
                    if name.lower() not in HOP:
                        self.upstream.putheader(name, value)
                self.upstream.endheaders(body or None)
                got = self.upstream.getresponse()
                return got, got.read()
            except (OSError, http.client.HTTPException):
                self.upstream.close()
                self.upstream = None
                if fresh or not again:
                    raise
        raise AssertionError("unreachable")

    def handle_one(self):
        if "chunked" in (self.headers.get("Transfer-Encoding") or "").lower():
            self.close_connection = True
            return self.answer(501, [], b"the proxy does not pass chunked requests")
        length = int(self.headers.get("Content-Length") or 0)
        try:
            body = self.rfile.read(length)
        except OSError:
            body = None
        # The client went away mid-upload: there is nothing to pass on or answer.
        if body is None or len(body) < length:
            self.close_connection = True
            return
        if STATE.refuses(self.command, self.path):
            return self.own(503, [("Content-Type", "application/xml")], SLOW_DOWN)
        try:
            got, reply = self.forward(body)
        except (OSError, http.client.HTTPException) as error:
            with STATE.lock:
                STATE.upstream_errors += 1
            return self.own(502, [], repr(error).encode())
        STATE.passed_on(self.command, self.path, got.status)
        kept = [(n, v) for n, v in got.getheaders() if n.lower() not in HOP and n.lower() != "content-length"]
        length = got.getheader("Content-Length") if self.command == "HEAD" else None
        self.answer(got.status, kept, reply, length)

    do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = handle_one


class Control(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self):
        body = json.dumps(STATE.stats()).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.reply()

    def do_POST(self):
        path, _, query = self.path.partition("?")
        if path == "/reset":
            STATE.reset()
        elif path == "/throttle":
            STATE.throttle(float(urllib.parse.parse_qs(query)["seconds"][0]))
        self.reply()


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 512


def serve(listen, control, upstream):
    global UPSTREAM
    UPSTREAM = upstream
    servers = [Server(listen, Proxy), Server(control, Control)]
    for server in servers:
        threading.Thread(target=server.serve_forever, daemon=True).start()
    return servers


if __name__ == "__main__":
    serve(("0.0.0.0", int(sys.argv[1])), ("0.0.0.0", int(sys.argv[2])), sys.argv[3])
    threading.Event().wait()
