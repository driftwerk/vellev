"""perfn.py BASE_CALLGRIND HEAD_CALLGRIND : own instructions and calls in, by function, in the bench binary."""
import collections, re, sys

NAMED = re.compile(r"^(c?ob|c?fn)=\((\d+)\)(?:\s+(.*))?$")

def read(path):
    names = {"ob": {}, "fn": {}}
    obj = fn = callee = ""
    cost, calls = collections.Counter(), collections.Counter()
    after_calls = False
    for line in open(path):
        line = line.rstrip("\n")
        m = NAMED.match(line)
        if m:
            key, ident, name = m.groups()
            table = names[key.lstrip("c")]
            if name is not None:
                table[ident] = re.sub(r"::h[0-9a-f]{16}", "", name)
            if key == "ob": obj = table.get(ident, "")
            elif key == "fn": fn = table.get(ident, "")
            elif key == "cfn": callee = table.get(ident, "")
            continue
        if line.startswith("calls="):
            calls[callee] += int(line[6:].split()[0])
            after_calls = True
            continue
        if line and line[0] in "+-*0123456789":
            if after_calls:
                after_calls = False
                continue
            fields = line.split()
            if len(fields) >= 2 and "search_instructions" in obj or len(fields) >= 2 and "-bench" in obj:
                cost[fn] += int(fields[-1])
    return cost, calls

(base, base_calls), (head, head_calls) = read(sys.argv[1]), read(sys.argv[2])
total = sum(head.values()) - sum(base.values())
print(f"TOTAL base {sum(base.values())} head {sum(head.values())} diff {total:+}")
print("diff | base | head | calls base | calls head | function")
for name in sorted(set(base) | set(head), key=lambda n: -abs(head[n] - base[n])):
    if abs(head[name] - base[name]) >= 200:
        print(f"{head[name] - base[name]:+} | {base[name]} | {head[name]} | {base_calls[name]} | {head_calls[name]} | {name}")
