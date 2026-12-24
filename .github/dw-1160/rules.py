"""DW-1160: the pass rules for part B."""
import statistics


def memory_verdict(rounds, beside=()):
    """'pass', 'fail' or 'no result', and why."""
    every = list(rounds) + list(beside)
    dead = [r["tag"] for r in every if r["killed"] or r["lost"]]
    if dead:
        return "fail", f"killed or lost rows: {dead}"
    early = [r["tag"] for r in every if not r["finished"]]
    if early:
        return "no result", f"stopped early: {early}"
    old = [r["peak_mib"] for r in rounds if r["version"] == "old"]
    new = [r["peak_mib"] for r in rounds if r["version"] == "new"]
    if len(old) != 3 or len(new) != 3:
        return "no result", "not three rounds of each"
    allowed = statistics.median(old) + max(old) - min(old)
    verdict = "pass" if statistics.median(new) <= allowed else "fail"
    return verdict, f"old peaks {old}, new peaks {new}, new median {statistics.median(new)}, allowed {allowed}"


def backup_verdict(rounds):
    """Judged on new's worst round: every one adds 128 MiB or less."""
    if any(r["killed"] for r in rounds if r["version"] == "new"):
        return "fail", "new was killed"
    early = [r["tag"] for r in rounds if not r["finished"] or not r["searches_during"]["searches"]]
    if early:
        return "no result", f"stopped early or no search during the backup: {early}"
    old = [r for r in rounds if r["version"] == "old"]
    new = [r for r in rounds if r["version"] == "new"]
    if len(old) != 3 or len(new) != 3:
        return "no result", "not three rounds of each"
    failed = sum(r["searches_all"]["failed"] for r in new)

    def p99(rs):
        return [r["searches_during"]["p99_ms"] for r in rs]

    allowed = statistics.median(p99(old)) + max(p99(old)) - min(p99(old))
    adds = [r["adds_mib"] for r in new]
    old_adds = [r["adds_mib"] for r in old]
    why = (f"new adds {adds} MiB (old adds {old_adds}{'' if max(old_adds) > 128 else ': old shows no fault, so this proves less'}), "
           f"new p99 {p99(new)} ms, new failed during the backups {sum(r['searches_during']['failed'] for r in new)}, old p99 {p99(old)} ms, allowed median {allowed}, new failed searches {failed}")
    ok = max(adds) <= 128 and statistics.median(p99(new)) <= allowed and not failed
    return ("pass" if ok else "fail"), why
