"""AWS signature v4, header form: enough to make a bucket, to send the proxy
checks signed requests, and for the stand-in store to verify what reaches it."""
import datetime, hashlib, hmac, http.client, sys, urllib.parse

REGION = "us-east-1"
# Throwaway: a MinIO that lives as long as one job, on the runner itself.
KEY, SECRET = "vellevkey", "vellevsecret"


def _hmac(key, text):
    return hmac.new(key, text.encode(), hashlib.sha256).digest()


def _signature(method, path, query, headers, signed, payload_hash, stamp):
    pairs = sorted(urllib.parse.parse_qsl(query, keep_blank_values=True))
    canonical_query = "&".join(
        f"{urllib.parse.quote(k, safe='-_.~')}={urllib.parse.quote(v, safe='-_.~')}" for k, v in pairs)
    canonical = "\n".join([
        method, path, canonical_query,
        "".join(f"{name}:{headers[name].strip()}\n" for name in signed),
        ";".join(signed), payload_hash])
    day = stamp[:8]
    scope = f"{day}/{REGION}/s3/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = _hmac(_hmac(_hmac(_hmac(("AWS4" + SECRET).encode(), day), REGION), "s3"), "aws4_request")
    return scope, hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()


def sign(method, host, path, query="", body=b""):
    """The headers of a signed request."""
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    digest = hashlib.sha256(body).hexdigest()
    headers = {"host": host, "x-amz-content-sha256": digest, "x-amz-date": stamp}
    signed = sorted(headers)
    scope, signature = _signature(method, path, query, headers, signed, digest, stamp)
    headers["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={KEY}/{scope}, SignedHeaders={';'.join(signed)}, Signature={signature}")
    return headers


def verify(method, target, headers, body):
    """Whether a received request's signature holds for what was received."""
    low = {k.lower(): v for k, v in headers.items()}
    path, _, query = target.partition("?")
    try:
        fields = dict(part.strip().split("=", 1) for part in low["authorization"].split(" ", 1)[1].split(","))
        signed = fields["SignedHeaders"].split(";")
        digest = low["x-amz-content-sha256"]
        _, wanted = _signature(method, path, query, low, signed, digest, low["x-amz-date"])
    except (KeyError, ValueError, IndexError):
        return False
    body_holds = digest == "UNSIGNED-PAYLOAD" or digest == hashlib.sha256(body).hexdigest()
    return body_holds and hmac.compare_digest(wanted, fields["Signature"])


def request(method, host, path, body=b""):
    """The status of one signed request to host."""
    conn = http.client.HTTPConnection(host, timeout=30)
    conn.request(method, path, body=body, headers=sign(method, host, path, "", body))
    got = conn.getresponse()
    got.read()
    return got.status


if __name__ == "__main__":
    # mkbucket HOST:PORT BUCKET | status METHOD HOST:PORT PATH WANTED
    if sys.argv[1] == "mkbucket":
        status = request("PUT", sys.argv[2], "/" + sys.argv[3])
        sys.exit(0 if status == 200 else f"the bucket was not made: {status}")
    method, host, path, wanted = sys.argv[2:6]
    status = request(method, host, path, b"probe" if method == "PUT" else b"")
    print(method, path, status)
    sys.exit(0 if status == int(wanted) else 1)
