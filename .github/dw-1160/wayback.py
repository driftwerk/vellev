"""DW-1160 part A: old, new, old, old restarted, new (killed), old."""
import time

from common import *
from node import *
from compare import everything, compare, stored
from memory import fetch_model

ALL = [("chat", "saves"), ("hub", "memories"), ("hub", "vectors")]


def upserts(port, tenant, name, numbers, note):
    local = name != "vectors"
    changes = [{"op": "upsert", "collection": name, "id": oid(n), "properties": {"text": f"{note} {n} {words(n)}"},
                **({} if local else {"vector": vector(n)})} for n in numbers]
    for i in range(0, len(changes), 100):
        ask(port, "POST", f"/v1/tenants/{tenant}/changes", {"changes": changes[i:i + 100]})


def psql(query):
    return sh("docker", "exec", Now.pg, "psql", "-U", "vellev", "-d", "vellev", "-Atc", query)


def live_ids(base):
    """The ids a step's writes leave new, and those they delete."""
    deleted = {oid(n) for n in range(base + 5, base + 15)}
    return {oid(n) for n in [*range(base, base + 300), *range(0, 40)]} - deleted, deleted


def writes(port, base, note):
    """New rows, changed rows, patched rows and deletes, in each collection."""
    for tenant, name in ALL:
        upserts(port, tenant, name, range(base, base + 300), note)
        upserts(port, tenant, name, range(0, 40), f"{note} over")
        path = f"/v1/tenants/{tenant}"
        ask(port, "POST", path + "/changes", {"changes": [
            {"op": "patch", "collection": name, "id": oid(n), "properties": {"text": f"{note} patched {words(n)}"}}
            for n in range(50, 60)] + [{"op": "delete", "collection": name, "id": oid(n)} for n in range(base + 5, base + 15)]})
        text = f"{note} read back"
        ask(port, "PUT", f"{path}/collections/{name}/objects/{oid(base + 1)}",
            {"properties": {"text": text}, **({"vector": vector(1)} if name == "vectors" else {})})
        got = ask(port, "GET", f"{path}/collections/{name}/objects/{oid(base + 1)}")
        if got["properties"]["text"] != text:
            raise RuntimeError(f"not read back: {got}")


def wayback(sabotage):
    fetch_model()
    services()
    try:
        # Flushed every 200 rows, so there are segments and merges to read, not only logs.
        small = {"VELLEV_FLUSH_ROWS": "200"}
        oks, errors, exits, expected = [], [], [], set()
        wrote_as_told = []

        def step(version, label, base, before=None, kill=False, broken=False):
            port = start(IMAGES[version], **small)
            mport = metrics_port()
            say(f"{label}: migrations={psql('SELECT count(*) FROM vellev.schema_version')}")
            if before:
                if broken:
                    ask(port, "DELETE", f"/v1/tenants/hub/collections/vectors/objects/{oid(100)}")
                    say("SABOTAGE: one row deleted before the comparison")
                oks.append(compare(f"{label}, as found:", before, everything(port, ALL)))
            else:
                collection(port, "chat", "saves", local=True)
                collection(port, "hub", "memories", local=True)
                collection(port, "hub", "vectors")
            writes(port, base, label.split()[0] + str(base))
            time.sleep(20)
            if version == "new":
                for tenant in ("chat", "hub"):
                    ask(port, "POST", f"/v1/tenants/{tenant}/backups")
            say(f"{label}: wrote; merges={merges(metrics(mport))} files in the store={len(stored('vellev-data'))}")
            held = everything(port, ALL, first=True)
            # Every acknowledged write is there and every delete took effect.
            new_ids, deleted = live_ids(base)
            expected.difference_update(deleted)
            expected.update(new_ids)
            wrote_as_told.append(all(set(c["objects"]) == expected for c in held.values()))
            say(f"  {label}: holds exactly what was written: {wrote_as_told[-1]}")
            state, bad = stop(kill)
            errors.extend(bad)
            if not kill and (state["ExitCode"] or state["OOMKilled"]):
                exits.append(state["ExitCode"])
            return held

        held = step("old", "old, first", 0)
        held = step("new", "new, on old's data", 1000, held, broken=sabotage)
        held = step("old", "old, way back", 2000, held)
        held = step("old", "old, restarted", 3000, held)
        held = step("new", "new, again", 4000, held, kill=True)
        say("the new node was killed, not stopped, before this one")
        held = step("old", "old, after a kill", 5000, held)
        ok = len(oks) == 5 and all(oks) and all(wrote_as_told) and not errors and not exits
        return ("pass" if ok else "fail"), {"comparisons": oks, "held_what_was_written": wrote_as_told,
                                            "log_errors": len(errors), "bad_exits": exits}
    finally:
        clean()
