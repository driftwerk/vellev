"""In front of an S3 stand-in: every request waits 20 ms, segment uploads can
be held, and the logs read are counted. slow.py UPSTREAM_HOST UPSTREAM_PORT"""
import http.client, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST, PORT = sys.argv[1], int(sys.argv[2])
gate = threading.Event(); gate.set()
lock = threading.Lock()
logs_read = 0

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def say(self, status, headers, body):
        self.send_response_only(status)
        for k, v in headers:
            if k.lower() not in ("content-length", "transfer-encoding", "connection"):
                self.send_header(k, v)
        length = dict((k.lower(), v) for k, v in headers).get("content-length")
        self.send_header("content-length", length if self.command == "HEAD" and length else str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def forward(self):
        global logs_read
        if self.path in ("/__hold", "/__release", "/__logs"):
            if self.path == "/__hold": gate.clear()
            if self.path == "/__release": gate.set()
            with lock:
                said, logs_read = str(logs_read), 0
            return self.say(200, [], said.encode())
        body = self.rfile.read(int(self.headers.get("content-length") or 0))
        path = self.path.split("?")[0]
        if self.command == "PUT" and "/segment/" in path:
            gate.wait()
        if self.command == "GET" and "/log/" in path:
            with lock:
                logs_read += 1
        time.sleep(0.02)
        upstream = http.client.HTTPConnection(HOST, PORT, timeout=120)
        upstream.request(self.command, self.path, body, dict(self.headers))
        got = upstream.getresponse()
        answer, headers = got.read(), got.getheaders()
        upstream.close()
        self.say(got.status, headers, answer)

    do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = forward

class Server(ThreadingHTTPServer):
    request_queue_size = 256

Server(("0.0.0.0", 8000), Handler).serve_forever()
