"""DW-1160 part B: memory under load, three rounds of each version, alternating, on one runner."""
import http.client, json, time

from common import *
from node import *
from sample import Sampler
from clients import mp, fill, Clients, searched, warm_up
from rules import memory_verdict

# For each tenant: rows, rows a second, rows a request. Then searches a second and
# settings of the load's own.
LOADS = {
    "production": ({"one": (64_000, 100, 25)}, 20, {"VELLEV_FLUSH_ROWS": "10000"}),
    "production-50000": ({"one": (64_000, 100, 25)}, 20, {"VELLEV_FLUSH_ROWS": "50000"}),
    "steady": ({"one": (260_000, 800, 250), "two": (10_000, 30, 250), "three": (10_000, 30, 250)}, 5, {}),
    # Only to show that a lost row and a dead node are seen.
    "tiny": ({"one": (3_000, 100, 250)}, 5, {"VELLEV_FLUSH_ROWS": "1000"}),
}


def count(port, tenant):
    held = ask(port, "POST", f"/v1/tenants/{tenant}/collections/notes/count", {})
    return held.get("count", held.get("objects"))


def fetch_model():
    """Once, before any measured round, so that none of them downloads the model."""
    services()
    try:
        warm_up(start(OLD))
        stop()
    except RuntimeError as error:
        raise NoResult(f"the model could not be fetched: {error!r}")
    finally:
        clean()


def held_rows(port, acked, embedded, finished):
    """The tenants that hold fewer rows than were acknowledged, or, all writes done, other than them."""
    wrong = []
    # The warm-up row is one more than the embedder wrote.
    for tenant, wanted in [*((t, v.value) for t, v in acked.items()), ("local", embedded + 1)]:
        held = count(port, tenant)
        say(f"  {tenant}: acknowledged {wanted}, holds {held}")
        if held < wanted or (finished and held != wanted):
            wrong.append(tenant)
    return wrong


def memory_round(version, load, tag, sabotage=None):
    writers, rate, settings = LOADS[load]
    say(f"round {tag}: {version} {load} {writers} searches/s={rate} {settings}")
    services()
    try:
        port = start(IMAGES[version], **settings)
        mport = metrics_port()
        sampler = Sampler()
        tenants = list(writers)
        for tenant in tenants:
            collection(port, tenant, "notes")
        try:
            warm_up(port)
        except RuntimeError:
            if running():
                raise
        longest = max(rows / per_second for rows, per_second, _ in writers.values())
        began = time.time()
        deadline = began + 2 * longest + 300
        acked = {t: mp.Value("q", 0) for t in tenants}
        jobs = {t: mp.Process(target=fill, args=(port, t, *writers[t], deadline, acked[t]), daemon=True) for t in tenants}
        for job in jobs.values():
            job.start()
        clients = Clients(port, tag, tenants, rate, 8, 0)
        last, settled, died, clients_stopped, took = 0, None, False, False, {}
        while any(j.is_alive() for j in jobs.values()) or not settled or time.time() < settled:
            for t, job in jobs.items():
                if t not in took and not job.is_alive():
                    took[t] = time.time() - began
            if not settled and len(took) == len(jobs):
                # Both clients must have lasted as long as the writers.
                clients_stopped = not clients.alive()
                settled = time.time() + 90
            if sabotage == "kill" and time.time() - began > 10:
                sh("docker", "kill", Now.node)
                say("SABOTAGE: the node killed under load")
            if not running():
                died = True
                say("THE NODE DIED")
                break
            if time.time() - last > 60 and sampler.samples:
                last = time.time()
                say(f"  unreclaimable={sampler.samples[-1][1]:.0f}MiB anon={sampler.samples[-1][2]:.0f}MiB "
                    f"merges={merges(metrics(mport))} " + " ".join(f"{k}={v.value}" for k, v in acked.items())
                    + f" embedded={clients.embedded.value}")
            time.sleep(1)
        if died:
            for job in jobs.values():
                job.kill()
        for job in jobs.values():
            job.join()
        clients.finish()
        wrote_all = all(acked[t].value == writers[t][0] and jobs[t].exitcode == 0 for t in tenants)
        lost, m = [], ""
        if not died:
            try:
                m = metrics(mport)
                if sabotage == "row":
                    ask(port, "DELETE", f"/v1/tenants/one/collections/notes/objects/{oid(0)}")
                    say("SABOTAGE: one acknowledged row deleted")
                lost = held_rows(port, acked, clients.embedded.value, wrote_all and not clients_stopped)
            except (RuntimeError, OSError, http.client.HTTPException):
                if running():
                    raise
                died = True
                say("THE NODE DIED")
        sampled = sampler.covered()
        sampler.finish()
        state, bad = stop()
        killed = died or state["OOMKilled"] or bool(sampler.events.get("oom_kill"))
        searches = searched(clients.path)
        # A load that was not applied measures nothing: the writers at nine tenths of their
        # rate at least, and no more than one search in a hundred unanswered.
        kept_up = wrote_all and all(took[t] <= writers[t][0] / writers[t][1] / 0.9 + 10 for t in tenants)
        kept_up = kept_up and searches["searches"] > 0 and searches["failed"] <= searches["searches"] / 100
        # One flush of 64,000 rows at 50,000 gives nothing to merge, but it must have happened.
        if load == "production-50000":
            worked = any(float(l.rsplit(" ", 1)[1]) > 0 for l in m.splitlines() if l.startswith("vellev_segments"))
        else:
            worked = merges(m).get("committed", 0) > 0
        result = {
            "tag": tag, "version": version, "load": load, "killed": killed, "lost": lost,
            "finished": bool(kept_up and worked and sampled and not clients_stopped and clients.embedded.value > 0),
            "writers_took_s": {t: round(v) for t, v in took.items()}, "peak_mib": sampler.highest(),
            "peak_anon_mib": sampler.highest(2), "cgroup_peak_with_cache_mib": round(sampler.peak),
            "samples": len(sampler.samples), "oom_events": sampler.events, "merges": merges(m),
            "embedded": clients.embedded.value, "log_errors": len(bad), "searches": searches,
        }
        say("ROUND", json.dumps(result))
        return result
    finally:
        clean()


def memory(load, sabotage):
    fetch_model()
    if sabotage:
        r = memory_round("new", "tiny", f"sabotage-{sabotage}", sabotage=sabotage)
        return ("fail" if r["lost"] or r["killed"] else "pass"), r
    rounds = [memory_round(v, load, f"{load}-{n}-{v}") for n in (1, 2, 3) for v in ("old", "new")]
    beside = []
    if load == "production":
        beside = [memory_round(v, "production-50000", f"production-50000-{v}") for v in ("old", "new")]
    verdict, why = memory_verdict(rounds, beside)
    say("why:", why)
    return verdict, {"rounds": rounds, "at_50000": beside, "why": why}
