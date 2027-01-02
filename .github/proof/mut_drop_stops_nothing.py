import sys
path='crates/vellev-node/src/lib.rs'
old='            if writer.stop_merges_aborting(aborting) {'
new='            if false && writer.stop_merges_aborting(aborting) {'
s=open(path).read()
assert s.count(old)==1,(path,s.count(old))
open(path,"w").write(s.replace(old,new))
print("mutated",path)
