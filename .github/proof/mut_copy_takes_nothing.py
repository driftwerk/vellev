import sys
path='crates/vellev-storage/src/partition.rs'
old='                        return self.taking_index(loaded, index, &meta.key, &catalog).await;'
new='                        let _ = (index, &catalog);\n                        return Ok(loaded);'
s=open(path).read()
assert s.count(old)==1,(path,s.count(old))
open(path,"w").write(s.replace(old,new))
print("mutated",path)
