"""Scratch: which code holds the bytes, at the dumps with the most of them."""
import collections, glob, math, re, subprocess, sys

def read(path):
    lines = open(path, errors="replace").read().split("\n")
    rate = int(lines[0].split("/")[1])
    stacks, addrs, base = [], None, None
    for line in lines[1:]:
        if line.startswith("@ "):
            addrs = [int(a, 16) for a in line[2:].split()]
        elif addrs is not None and (m := re.match(r"\s*t\*: (\d+): (\d+)", line)):
            n, b = int(m[1]), int(m[2])
            if n:
                stacks.append((b / (1 - math.exp(-b / n / rate)), addrs))
            addrs = None
        elif base is None and line.endswith("/usr/local/bin/vellev"):
            base = int(line.split("-")[0], 16)
    return stacks, base

dumps = glob.glob(sys.argv[1] + "/*.heap")
total = {d: sum(s for s, _ in read(d)[0]) for d in dumps}
order = sorted(dumps, key=lambda d: int(d.rsplit(".i", 1)[1].split(".")[0]))
best = max(dumps, key=total.get)
print("dumps", len(dumps), "best", best, int(total[best]) >> 20, "MiB")
print("totals, every 25th:", [int(total[d]) >> 20 for d in order[::25]])
# The peak, and the highest of the last fifty: what was there just before the kill.
for path in dict.fromkeys([best, max(order[-50:], key=total.get)]):
    stacks, base = read(path)
    wanted = sorted({a - base - 1 for _, st in stacks for a in st if 0 <= a - base < 1 << 31})
    said = subprocess.run(["addr2line", "-a", "-f", "-C", "-i", "-e", sys.argv[2]], input="\n".join(map(hex, wanted)),
                          capture_output=True, text=True, check=True).stdout.split("\n")
    names, at, i = {}, None, 0
    while i < len(said):
        if said[i].startswith("0x"):
            at = int(said[i], 16)
            names[at] = []
            i += 1
        elif said[i]:
            names[at].append((said[i], re.sub(r".*/(crates/|registry/src/[^/]*/)", "", said[i + 1])))
            i += 2
        else:
            i += 1
    groups = collections.Counter()
    deep = collections.Counter()
    for size, st in stacks:
        frames = [f for a in st for f in names.get(a - base - 1, [])]
        ours = [f"{f[:110]} ({p})" for f, p in frames if "vellev" in f and "Allocator" not in f and "alloc::" not in f[:40]]
        groups[tuple(ours[:7]) or tuple(f[:110] for f, _ in frames[:8])] += size
        short = [f"{p}" for f, p in frames if p.startswith("vellev")]
        for tag, mark in (("ANSWER", "format.rs:15"), ("INDEX", "text.rs:"), ("MERGE", "state.rs:841"), ("COPY", "state.rs:3937")):
            if any(mark in p for p in short):
                deep[(tag, " < ".join(dict.fromkeys(short)))] += size
                break
    print(f"\n=== {path}: {int(total[path]) >> 20} MiB")
    for key, size in groups.most_common(30):
        print(f"\n--- {int(size) >> 20} MiB")
        for frame in key:
            print("   ", frame)
    print("\n##### callers")
    for (tag, chain), size in deep.most_common(16):
        print(f"DEEP {tag} {int(size) >> 20} MiB: {chain.replace('vellev-', '')}")
