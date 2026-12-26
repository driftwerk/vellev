"""Scratch only (DW-1052). Run after marks.py, on #348 with #366: names each load."""
import pathlib


def rw(path, old, new, count=1):
    p = pathlib.Path(path)
    s = p.read_text()
    assert s.count(old) == count, (path, old, s.count(old))
    p.write_text(s.replace(old, new))


def mark(said):
    return f'vellev_storage::mark(format_args!("{said}"));\n'


R = "crates/vellev-node/src/reading.rs"
L = "crates/vellev-node/src/lib.rs"
rw(R, "        let follower = self\n            .loads\n", "        " + mark("copy: load begins") + "        let follower = self\n            .loads\n")
rw(R, "        follower.loading_into(self.loads.clone());\n", "        " + mark("copy: load ends") + "        follower.loading_into(self.loads.clone());\n")
rw(R, "        let (mark, following, mut waits) = {\n", "        " + mark("writer: taking the copy") + "        let (mark, following, mut waits) = {\n")
rw(R, "            self.replays.got_in(tenant);\n", "            " + mark("writer: copy gone") + "            self.replays.got_in(tenant);\n", 2)
rw(L, "        let load = self.loads.of(|| Box::pin(opening));\n", "        " + mark("writer: load begins") + "        let load = self.loads.of(|| Box::pin(opening));\n")
rw(L, "    pub async fn tenant(&self, tenant: &TenantId) -> Result<Arc<Tenant>> {\n", "    pub async fn tenant(&self, tenant: &TenantId) -> Result<Arc<Tenant>> {\n        " + mark("writer: asked for"))
