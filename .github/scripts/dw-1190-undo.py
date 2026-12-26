#!/usr/bin/env python3
"""Undo one change of DW-1190, alone: `dw-1190-undo.py bounded|reading|case`.
Fails if the text to undo is not there exactly once."""
import sys


def edit(path, old, new):
    s = open(path).read()
    assert s.count(old) == 1, f"{path}: the text to undo is there {s.count(old)} times"
    open(path, "w").write(s.replace(old, new))


what = sys.argv[1]
if what == "bounded":
    edit(
        "crates/vellev-storage/src/coordinator/bounded.rs",
        """    async fn committed_held(
        &self,
        key: &PartitionKey,
    ) -> Result<Option<(Committed, Option<NodeId>)>> {
        self.bounded(CoordinatorOp::Read, self.inner.committed_held(key))
            .await
    }

""",
        "",
    )
elif what == "reading":
    path = "crates/vellev-node/src/reading.rs"
    edit(
        path,
        "let (committed, holder) = self.committed_held(tenant).await?;",
        "let committed = self.committed(tenant).await?;",
    )
    edit(
        path,
        """                        holder.as_ref() == Some(&self.0.settings.node)
""",
        """                        let holder = self.0.coordinator.holder(&key(tenant)).await?;
                        holder.as_ref() == Some(&self.0.settings.node)
""",
    )
elif what == "case":
    edit(
        "crates/vellev-storage/src/coordinator/postgres.rs",
        "CASE WHEN lease_expires_at > now() THEN lease_holder END AS lease_holder,",
        "lease_holder,",
    )
else:
    sys.exit(f"no such undo: {what}")
