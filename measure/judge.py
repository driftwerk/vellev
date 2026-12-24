"""Whether a case's samples can be used. A life is one run of the node's process:
{"rows": [(t, anon MiB, gauges)], "ran": seconds it was watched, "died": bool}."""
GAP = 15


def judge(lives, crashed):
    """(why the samples cannot be used or None, what to note beside the figures)."""
    notes, why = [], None
    if crashed:
        return f"the sampler crashed: {crashed[0]}", notes
    if not lives or not lives[0]["rows"]:
        return "no sample was taken", notes
    for n, life in enumerate(lives, 1):
        times = [r[0] for r in life["rows"]]
        ran = life["ran"]
        if life["died"]:
            quiet = ran - (times[-1] if times else 0)
            notes.append(f"life {n}: killed at {ran:.2f}s, no sample in the last {quiet:.2f}s before it")
            ran = times[-1] if times else 0
        gap = max((b - a for a, b in zip([0.0] + times, times + [ran])), default=0)
        if gap > GAP:
            why = why or f"life {n}: {gap:.0f}s went unsampled while the node ran"
    if max(r[1] for r in lives[0]["rows"]) < 100:
        why = why or "anonymous memory never read above 100 MiB"
    if not any(r[2] for r in lives[0]["rows"]):
        why = why or "the node's metrics were never read"
    return why, notes
