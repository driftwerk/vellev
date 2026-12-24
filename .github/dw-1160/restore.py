"""DW-1160 part A: a backup with a large file, taken by each version and restored by the other."""
import json, time

from common import *
from node import *
from compare import everything, compare, stored

BIG = [("big", "notes")]
BIG_ROWS = 20_000
# A backup copies a file larger than this in parts.
PART = 16 * MIB


def changes(port, made):
    ask(port, "POST", "/v1/tenants/big/changes", {"changes": made})


def rows(numbers, note):
    return [{"op": "upsert", "collection": "notes", "id": oid(n),
             "properties": {"text": f"{note} {n} {words(n)}"}, "vector": vector(n)} for n in numbers]


def restore_one(writer, restorer, sabotage):
    say(f"backup on {writer}, restore on {restorer}")
    services()
    try:
        settings = {"VELLEV_FLUSH_ROWS": str(BIG_ROWS), "VELLEV_BACKUPS_SCHEDULED": "false"}
        port = start(IMAGES[writer], **settings)
        collection(port, "big", "notes")
        for first in range(0, BIG_ROWS, 250):
            changes(port, rows(range(first, first + 250), "first"))
        began = time.time()
        while not any(size > PART for _, size, _ in stored("vellev-data")):
            if time.time() - began > 300:
                raise NoResult("no large file was flushed")
            time.sleep(5)
        changes(port, rows(range(BIG_ROWS, BIG_ROWS + 300), "tail"))
        at_backup = everything(port, BIG, first=True)
        backup = ask(port, "POST", "/v1/tenants/big/backups", tries=1, timeout=900)
        large = [(size, etag) for _, size, etag in stored("vellev-backups") if size > PART]
        # The store ends the ETag of a file uploaded in parts with how many.
        parts = [(size, etag) for size, etag in large if "-" in etag]
        say(f"  backup {backup['id']}: files={backup.get('files')} larger than a part={len(large)} "
            f"uploaded in parts={[(size // MIB, etag.rsplit('-', 1)[-1]) for size, etag in parts]}")
        if not parts:
            raise NoResult("no backup file was large enough to be uploaded in parts")
        changes(port, rows(range(0, 100), "after") + rows(range(30_000, 30_100), "after")
                + [{"op": "delete", "collection": "notes", "id": oid(n)} for n in range(200, 300)])
        if compare("  (must differ) after more writes:", at_backup, everything(port, BIG)):
            raise NoResult("the writes after the backup changed nothing")
        state_before, bad_before = stop()
        port = start(IMAGES[restorer], **settings)
        restored = ask(port, "POST", "/v1/tenants/big/restore", {"backup": backup["id"]}, timeout=900)
        say(f"  restored: {json.dumps(restored)[:300]}")
        if sabotage:
            ask(port, "DELETE", f"/v1/tenants/big/collections/notes/objects/{oid(1000)}")
            say("SABOTAGE: one row deleted before the comparison")
        same = compare("  restored:", at_backup, everything(port, BIG))
        state_restored, bad_restored = stop()
        # Again with an empty cache: what is compared is then read from the restored files.
        sh("docker", "volume", "rm", Now.cache)
        port = start(IMAGES[restorer], **settings)
        same &= compare("  restored, read afresh:", at_backup, everything(port, BIG))
        state_after, bad_after = stop()
        bad_exits = [s["ExitCode"] for s in (state_before, state_restored, state_after) if s["ExitCode"] or s["OOMKilled"]]
        return {"backup_on": writer, "restored_on": restorer, "same": same, "bad_exits": bad_exits,
                "log_errors": len(bad_before) + len(bad_restored) + len(bad_after), "files_uploaded_in_parts": len(parts)}
    finally:
        clean()


def restore(sabotage):
    if sabotage:
        r = restore_one("new", "old", True)
        return ("pass" if r["same"] and not r["log_errors"] else "fail"), r
    both = [restore_one("new", "old", False), restore_one("old", "new", False)]
    ok = all(r["same"] and not r["log_errors"] and not r["bad_exits"] for r in both)
    return ("pass" if ok else "fail"), both
