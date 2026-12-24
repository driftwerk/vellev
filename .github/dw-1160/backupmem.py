"""DW-1160 part B: what one backup adds to the node's memory and to its searches."""
import http.client, json, time

from common import *
from node import *
from sample import Sampler
from clients import mp, fill, Clients, searched, warm_up
from memory import fetch_model
from rules import backup_verdict

BACKUP_ROWS = 232_000


def load_and_settle(port, mport):
    """Load the tenant and wait for its merges. False if the node died."""
    acked = mp.Value("q", 0)
    writer = mp.Process(target=fill, args=(port, "one", BACKUP_ROWS, 860, 250, time.time() + 1200, acked), daemon=True)
    writer.start()
    while writer.is_alive():
        if not running():
            writer.kill()
            return False
        time.sleep(1)
    if writer.exitcode or acked.value != BACKUP_ROWS:
        raise NoResult(f"loaded {acked.value} of {BACKUP_ROWS}")
    # Until no merge has ended for two minutes.
    seen, since, began = None, time.time(), time.time()
    while seen is None or time.time() - since < 120:
        if not running():
            return False
        if time.time() - began > 900:
            raise NoResult("merges never settled")
        text = metrics(mport)
        if text and merges(text) != seen:
            seen, since = merges(text), time.time()
        time.sleep(5)
    return True


def backup_round(version, tag):
    say(f"round {tag}: {version}, a backup of {BACKUP_ROWS} rows")
    services()
    try:
        port = start(IMAGES[version])
        mport = metrics_port()
        # Ten samples a second: a part held for a moment must not fall between two.
        sampler = Sampler(every=0.1)
        collection(port, "one", "notes")
        try:
            warm_up(port)
        except RuntimeError:
            if running():
                raise
        clients = Clients(port, tag, ["one"], 20, 1, 10)
        result = {"tag": tag, "version": version, "killed": True, "finished": False, "adds_mib": None}
        asked = ended = status = None
        if load_and_settle(port, mport):
            asked = time.time()
            try:
                status, text = ask(port, "POST", "/v1/tenants/one/backups", raw=True, timeout=900)
            except (OSError, http.client.HTTPException) as error:
                status, text = 0, repr(error).encode()
            ended = time.time()
            time.sleep(10)
            say(f"  backup: status={status} took {ended - asked:.1f}s {text[:200]!r}")
        alive, lasted, sampled = running(), clients.alive(), sampler.covered()
        clients.finish()
        sampler.finish()
        state, bad = stop()
        result["killed"] = not alive or state["OOMKilled"] or bool(sampler.events.get("oom_kill"))
        highest = sampler.highest()
        result.update(round_highest_unreclaimable_mib=highest, headroom_unreclaimable_mib=LIMIT_MIB - highest,
                      cgroup_peak_with_cache_mib=round(sampler.peak), log_errors=len(bad),
                      searches_all=searched(clients.path))
        if asked:
            before = sampler.median(asked - 60, asked)
            during = sampler.highest(since=asked, until=ended + 5)
            result.update(
                finished=status == 201 and lasted and (sampled or result["killed"]),
                files=json.loads(text).get("files") if status == 201 else None,
                backup_seconds=round(ended - asked, 1), before_mib=before, highest_during_mib=during,
                adds_mib=during - before, searches_before=searched(clients.path, asked - 60, asked),
                searches_during=searched(clients.path, asked, ended))
        say("ROUND", json.dumps(result))
        return result
    finally:
        clean()


def backupmem():
    fetch_model()
    rounds = [backup_round(v, f"backup-{n}-{v}") for n in (1, 2, 3) for v in ("old", "new")]
    verdict, why = backup_verdict(rounds)
    say("why:", why)
    return verdict, {"rounds": rounds, "why": why}
