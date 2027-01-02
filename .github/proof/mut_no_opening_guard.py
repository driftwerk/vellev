import sys
path = 'crates/vellev-node/src/lib.rs'
s = open(path).read()
old = """        let mut marked = OpeningLost {
            node: self,
            tenant: Some(tenant),
        };
"""
assert s.count(old) == 1, (path, s.count(old))
s = s.replace(old, "")
old2 = "        marked.tenant = None;\n"
assert s.count(old2) == 1, (path, s.count(old2))
s = s.replace(old2, "")
open(path, "w").write(s)
print("mutated", path)
