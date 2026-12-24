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

def symbols(stacks, base):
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
            names[at].append(said[i] + " " + said[i + 1])
            i += 2
        else:
            i += 1
    return names

KINDS = (("text", "vellev-index/src/text.rs"), ("flush_copy", "copy_rows"), ("merge_copy", "Run>::merged"),
         ("cleaner", "Manifest"), ("cleaner", "format::Answer"), ("vector", "vellev-index/src/vector.rs"),
         ("filter", "vellev-index/src/filter.rs"), ("apply", "apply_prepared"))
picked = list(dict.fromkeys([best] + order[-8:]))
read_ = {d: read(d) for d in picked}
names = symbols([s for d in picked for s in read_[d][0]], read_[picked[0]][1])
for d in picked:
    stacks, base = read_[d]
    by = collections.Counter()
    for size, st in stacks:
        chain = " ".join(f for a in st for f in names.get(a - base - 1, []))
        by[next((k for k, mark in KINDS if mark in chain), "rest")] += size
    print("DUMP", d.rsplit("/", 1)[1], "total", int(total[d]) >> 20, {k: int(v) >> 20 for k, v in by.most_common()})

# The last dump, every owner by its innermost frames of ours.
import re as _re
last = order[-1]
stacks, base = read_[last]
groups = collections.Counter()
for size, st in stacks:
    frames = [f for a in st for f in names.get(a - base - 1, [])]
    ours = [_re.sub(r"<[^<>]*>", "", _re.sub(r"<[^<>]*>", "", f.split(" /")[0]))[:70] + " " + f.rsplit("/", 1)[-1]
            for f in frames if "vellev" in f and "allocator.rs" not in f and "/rustc/" not in f]
    groups[" < ".join(ours[:4]) or frames[0][:150]] += size
for key, size in groups.most_common(22):
    print(f"OWNER {int(size) >> 20} MiB | {key}")
