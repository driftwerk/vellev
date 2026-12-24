"""DW-1160 part A: take everything a node holds, and compare it with what was there before."""
import hashlib, json, re, urllib.parse

from common import *


def everything(port, which, first=False):
    """Every object, whole, of every collection, and what some searches answer."""
    held = {}
    for tenant, name in which:
        path = f"/v1/tenants/{tenant}/collections/{name}"
        objects, after = {}, None
        while True:
            page = ask(port, "POST", f"{path}/list", {"limit": 500, "vectors": True, **({"after": after} if after else {})})
            rows = page["objects"]
            for row in rows:
                if first and not row.get("vector"):
                    raise NoResult(f"an object listed with no vector: {tenant}/{name} {row['id']}")
                whole = json.dumps([row.get("properties"), row.get("vector")], sort_keys=True)
                objects[row["id"]] = hashlib.sha256(whole.encode()).hexdigest()
            if len(rows) < 500:
                break
            after = rows[-1]["id"]

        def hits(kind, body):
            return [hit["id"] for hit in ask(port, "POST", f"{path}/{kind}", body)["results"]]

        keyword = [hits("keyword", {"text": text, "limit": 10}) for text in ("heron quartz", "amber", "willow pine slate")]
        nearest = [hits("nearest", {"vector": vector(n), "limit": 10}) for n in (7, 8, 9)]
        if first and (not objects or not all(keyword) or not all(nearest)):
            raise NoResult(f"nothing to compare in {tenant}/{name}")
        held[f"{tenant}/{name}"] = {"objects": objects, "keyword": keyword, "nearest": nearest}
    return held


def compare(label, before, after):
    ok = True
    for name, was in before.items():
        now = after[name]
        gone = was["objects"].keys() - now["objects"].keys()
        new = now["objects"].keys() - was["objects"].keys()
        changed = [k for k in was["objects"].keys() & now["objects"].keys() if was["objects"][k] != now["objects"][k]]
        same = [was[k] == now[k] for k in ("keyword", "nearest")]
        ok &= not gone and not new and not changed and all(same)
        say(f"  {label} {name}: {len(now['objects'])} objects, missing={len(gone)} extra={len(new)} "
            f"changed={len(changed)} same keyword/nearest answers={same}")
    return ok


def stored(bucket):
    """Every file of a bucket: its key, size and ETag."""
    files, token = [], ""
    while True:
        text = sh("docker", "exec", Now.store, "wget", "-q", "-O", "-",
                  f"http://127.0.0.1:9090/{bucket}?list-type=2&max-keys=1000{token}")
        for entry in re.findall(r"<Contents>(.*?)</Contents>", text, re.S):
            def field(name):
                return re.search(f"<{name}>(.*?)</{name}>", entry, re.S)[1]
            files.append((field("Key"), int(field("Size")), field("ETag").replace("&quot;", "").strip('"')))
        more = re.search(r"<NextContinuationToken>([^<]+)<", text)
        if not more:
            return files
        token = "&continuation-token=" + urllib.parse.quote(more[1], safe="")
