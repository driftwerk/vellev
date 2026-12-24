"""sym.py BINARY DUMP COLLAPSED NAME : the dump's bytes by the innermost frames that allocated them."""
import collections, re, subprocess, sys
binary, dump, collapsed, name = sys.argv[1:5]
loads = subprocess.run(["readelf", "-lW", binary], capture_output=True, text=True).stdout
code = next(l.split() for l in loads.splitlines() if l.strip().startswith("LOAD") and " R E " in l)
delta = int(code[2], 16) - int(code[1], 16)
mapped = next(l.split() for l in open(dump) if " r-xp " in l and l.rstrip().endswith("/vellev"))
base = int(mapped[0].split("-")[0], 16) - (int(mapped[2], 16) + delta)
rows = []
for line in open(collapsed):
    stack, n = line.rstrip().rsplit(" ", 1)
    rows.append((int(n), [int(a, 16) for a in stack.split(";") if a.startswith("0x")]))
addresses = sorted({a for _, stack in rows for a in stack})
said = subprocess.run(["addr2line", "-e", binary, "-f", "-i", "-C", "-a"] + [hex(max(a - base - 1, 0)) for a in addresses],
                      capture_output=True, text=True).stdout.split("\n")
frames, at, i = {}, -1, 0
while i < len(said):
    if said[i].startswith("0x") and ":" not in said[i]:
        at += 1; frames[addresses[at]] = []; i += 1
    elif not said[i]:
        i += 1
    else:
        frames[addresses[at]].append((said[i], said[i + 1])); i += 2

def short(function):
    while True:
        less = re.sub(r"<[^<>]*>", "", function)
        if less == function:
            return function.split("::h")[0].replace("{closure", "{c")[-60:]
        function = less

groups = collections.Counter()
for n, stack in rows:
    # Innermost last, and without the allocator's own frames.
    out = [f for a in stack for f in reversed(frames.get(a, []))]
    out = [(f, l) for f, l in out if not any(x in l for x in ("jemalloc", "allocator.rs", "library/alloc/src/alloc.rs", "library/alloc/src/raw_vec"))]
    ours = [short(f) + " [" + l.split("crates/")[-1].split(" ")[0] + "]" for f, l in out if l.startswith("/src/crates")]
    near = [short(f) + " (" + re.sub(r".*/(index\.crates\.io-[0-9a-f]+|library)/", "", l).split(" ")[0] + ")" for f, l in out[-4:]]
    groups[(" < ".join(reversed(near)), " < ".join(ours[-2:][::-1]))] += n
total = sum(groups.values())
print(f"HELD {name}: {total / 2**20:.0f} MiB at the dump")
for (near, ours), n in groups.most_common(12):
    print(f"HELD {name} {n / 2**20:7.1f} MiB\n     in  {near}\n     for {ours}")
