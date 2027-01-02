import sys
path='crates/vellev-storage/src/partition.rs'
old='    fn wait_after_stopped_repair(&self, key: &str) {\n        let stops = {'
new='    fn wait_after_stopped_repair(&self, key: &str) {\n        self.merges_closed.store(true, Ordering::SeqCst);\n        let stops = {'
s=open(path).read()
assert s.count(old)==1,(path,s.count(old))
open(path,"w").write(s.replace(old,new))
print("mutated",path)
