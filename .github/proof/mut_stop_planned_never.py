import sys
path='crates/vellev-storage/src/partition.rs'
old='    pub fn stop_planned(&self, order: u64, close: bool) -> StoppedPlanned {\n        let under_way = lock(&self.merge_stop);'
new='    pub fn stop_planned(&self, order: u64, close: bool) -> StoppedPlanned {\n        let _ = (order, close);\n        if true {\n            return StoppedPlanned::Not;\n        }\n        let under_way = lock(&self.merge_stop);'
s=open(path).read()
assert s.count(old)==1,(path,s.count(old))
open(path,"w").write(s.replace(old,new))
print("mutated",path)
