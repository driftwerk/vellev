# Scratch only (DW-1052): add log marks to the source of one build, each with the anonymous
# memory the node had then. Run at the root of a checkout, before the image is built.
import pathlib

def rw(path, old, new):
    p = pathlib.Path(path)
    s = p.read_text()
    assert s.count(old) == 1, (path, old, s.count(old))
    p.write_text(s.replace(old, new))

P = "crates/vellev-storage/src/partition.rs"
S = "crates/vellev-storage/src/state.rs"
with open("crates/vellev-storage/src/lib.rs", "a") as out:
    out.write('''
/// Scratch: a step of an open, with the anonymous memory at it.
#[doc(hidden)]
pub fn mark(step: std::fmt::Arguments<'_>) {
    let stat = std::fs::read_to_string("/sys/fs/cgroup/memory.stat").unwrap_or_default();
    let anon = stat
        .lines()
        .find_map(|line| line.strip_prefix("anon "))
        .and_then(|bytes| bytes.parse::<u64>().ok());
    let at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_millis());
    eprintln!("MARK {at} anon_mib={} {step}", anon.map_or(0, |anon| anon >> 20));
}
''')

rw(P, "let own = tokio::sync::Semaphore::new(FETCHED_AHEAD);\n",
   "let own = tokio::sync::Semaphore::new(FETCHED_AHEAD);\n"
   '        crate::mark(format_args!("open: {} segments, {} logs to replay, {} decode slots", '
   "manifest.segments.len(), manifest.replay.len(), decodes.slots()));\n")
rw(P, "let bytes = self.fetch(&meta.key).await?;\n",
   "let bytes = self.fetch(&meta.key).await?;\n"
   '                    crate::mark(format_args!("fetched {} {} bytes", meta.key, bytes.len()));\n')
rw(P, "let mut file: SegmentFile = decode(&key, Kind::Segment, &bytes)?;\n",
   "let mut file: SegmentFile = decode(&key, Kind::Segment, &bytes)?;\n"
   '                        crate::mark(format_args!("decoded {key} {} rows", file.rows.len()));\n')
rw(P, "Loaded::fresh(file, vectors, stored).indexed_now(&key, &catalog)\n",
   "let loaded = Loaded::fresh(file, vectors, stored).indexed_now(&key, &catalog);\n"
   '                        crate::mark(format_args!("indexed {key}"));\n'
   "                        loaded\n")
rw(P, "let total = logs.len();\n",
   "let total = logs.len();\n"
   '        crate::mark(format_args!("waiting: {total} logs to replay in lots"));\n')
rw(P, "let replay = try_join_all(manifest.replay.iter()",
   'crate::mark(format_args!("all segments loaded"));\n'
   "        let replay = try_join_all(manifest.replay.iter()")
rw(P, "State::from_manifest(&key, manifest, segments)?\n",
   'crate::mark(format_args!("putting the state together"));\n'
   "                State::from_manifest(&key, manifest, segments)?\n")
rw(P, "self.replayed_together(together);\n        Ok(state)\n",
   "self.replayed_together(together);\n"
   '        crate::mark(format_args!("state put together"));\n'
   "        Ok(state)\n")
rw(S, "let mut live: Vec<_> = live.into_iter().collect();\n",
   'crate::mark(format_args!("rows attached"));\n'
   "                let mut live: Vec<_> = live.into_iter().collect();\n")
rw(S, "state.live = live.into_iter().collect();\n",
   "state.live = live.into_iter().collect();\n"
   '                crate::mark(format_args!("live map ordered"));\n')
rw("crates/vellev-node/src/lib.rs", "let still_held",
   'vellev_storage::mark(format_args!("node: writer opened"));\n        let still_held')
