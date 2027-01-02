import sys
path='crates/vellev-node/src/lib.rs'
old='            if writer.stop_merges_aborting(aborting) {'
new='            if false && writer.stop_merges_aborting(aborting) {'
s=open(path).read()
assert s.count(old)==1,(path,s.count(old))
open(path,"w").write(s.replace(old,new))
print("mutated",path)
old2="        tasks.iter().for_each(AbortHandle::abort);\n        (true, stopped)"
new2="        let _ = &tasks;\n        (true, stopped)"
s=open(path).read()
assert s.count(old2)==1,(path,s.count(old2))
open(path,"w").write(s.replace(old2,new2))
print("mutated again",path)

