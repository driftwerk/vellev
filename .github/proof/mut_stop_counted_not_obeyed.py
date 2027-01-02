path="crates/vellev-storage/src/partition.rs"
old='        if let Some(stop) = under_way.as_ref() {\n            stop.stop();\n        }\n        if !close || self.rows_passes.load(Ordering::SeqCst) > 0 {'
new='        if let Some(stop) = under_way.as_ref() {\n            let _ = stop;\n        }\n        if !close || self.rows_passes.load(Ordering::SeqCst) > 0 {'
s=open(path).read()
assert s.count(old)==1,(path,s.count(old))
open(path,"w").write(s.replace(old,new))
print("mutated",path)
