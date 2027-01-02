import sys
path='crates/vellev-storage/src/partition.rs'
old='                listed,\n                &name,\n                &rebuilt.curves,\n            )\n        })?'
new='                listed,\n                &format!("{name}x"),\n                &rebuilt.curves,\n            )\n        })?'
s=open(path).read()
assert s.count(old)==1,(path,s.count(old))
open(path,"w").write(s.replace(old,new))
print("mutated",path)
