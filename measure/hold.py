"""Scratch only (DW-1052). Run after marks.py: holds indexing until every segment is decoded.
The slot and the leave to fetch are let go before the wait, so it cannot deadlock."""
import pathlib
import re

P = pathlib.Path("crates/vellev-storage/src/partition.rs")
s = P.read_text()


def rw(old, new):
    global s
    assert len(re.findall(old, s)) == 1, old
    s = re.sub(old, lambda _: new, s)


rw(r"let own = tokio::sync::Semaphore::new\(FETCHED_AHEAD\);\n",
   "let own = tokio::sync::Semaphore::new(FETCHED_AHEAD);\n"
   "        // A reload takes its segments a few at a time: it is not held.\n"
   "        let together = if reloading.is_some() { 1 } else { manifest.segments.len() };\n"
   "        let all_decoded = Arc::new(tokio::sync::Barrier::new(together));\n")
rw(r"let threads = threads\.clone\(\);\n            async move \{",
   "let threads = threads.clone();\n            let all_decoded = all_decoded.clone();\n            async move {")
rw(r"let loaded = blocking\(move \|\| \{\n                    // Held until the work ends",
   "let indexing = (threads.clone(), catalog.clone(), decodes.clone());\n"
   "                let decoded = blocking(move || {\n                    // Held until the work ends")
rw(r"let loaded = Loaded::fresh\(file, vectors, stored\)\.indexed_now\(&key, &catalog\);\n"
   r"\s*crate::mark\(format_args!\(\"indexed \{key\}\"\)\);\n\s*loaded\n",
   "Ok::<_, StorageError>((key, file, vectors, stored))\n")
rw(r"// Held until it is decoded, unless the open ends first\.\n\s*drop\(fetching\);\n\s*loaded\n",
   "drop(fetching);\n"
   "                let (key, file, vectors, stored) = decoded?;\n"
   "                all_decoded.wait().await;\n"
   "                let (threads, catalog, decodes) = indexing;\n"
   "                let slot = decodes\n"
   "                    .slot(open)\n"
   "                    .await\n"
   "                    .ok_or_else(|| StorageError::Background(\"no slot to index in\".to_string()))?;\n"
   "                blocking(move || {\n"
   "                    let _slot = slot;\n"
   "                    threads.run(move || {\n"
   "                        let loaded = Loaded::fresh(file, vectors, stored).indexed_now(&key, &catalog);\n"
   "                        crate::mark(format_args!(\"indexed {key}\"));\n"
   "                        loaded\n"
   "                    })\n"
   "                })\n"
   "                .await?\n")
rw(r"if let Some\(loaded\) = held \{\n",
   "if let Some(loaded) = held {\n                    all_decoded.wait().await;\n")
P.write_text(s)
