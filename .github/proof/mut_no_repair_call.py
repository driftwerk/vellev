import sys
path='crates/vellev-node/src/lib.rs'
old='        let repaired = self.writer.indexes_pass(&flush_due).await;'
new='        let _ = &flush_due;\n        let repaired: vellev_storage::Result<Option<vellev_storage::coordinator::LogPosition>> =\n            Ok(None);'
s=open(path).read()
assert s.count(old)==1,(path,s.count(old))
open(path,"w").write(s.replace(old,new))
print("mutated",path)
