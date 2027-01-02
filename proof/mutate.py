"""Take one part of the named-backup change out, for a proof run only."""
import sys

BACKING = "crates/vellev-node/src/backing.rs"
STORAGE = "crates/vellev-storage/src/backups.rs"
CLIENT = "crates/vellev-client/src/lib.rs"

CHANGES = {
    "nothing": [],
    # The name is not written into the record.
    "name-not-kept": [(BACKING, "            named.cloned(),\n", "            None,\n")],
    # No look before the claim.
    "no-look-before-claim": [(
        BACKING,
        "            if let Some(named) = &named {\n                if let Some(made) = inner.made_as(&backups, &tenant, named).await? {",
        "            if let Some(named) = named.as_ref().filter(|_| false) {\n                if let Some(made) = inner.made_as(&backups, &tenant, named).await? {",
    )],
    # The look under the claim, its two branches apart.
    "under-claim-found-ignored": [(
        BACKING,
        "                    Ok(Some(made)) => {\n                        claim.let_go(false).await;\n                        return Ok(made);\n                    }\n",
        "                    Ok(Some(_)) => {}\n",
    )],
    "under-claim-refusal-ignored": [(
        BACKING,
        "                    Err(error) => {\n                        claim.let_go(false).await;\n                        return Err(error);\n                    }\n",
        "                    Err(_) => {}\n",
    )],
    # A repeat answered under the claim is noted as a backup made.
    "repeat-moves-schedule": [(
        BACKING,
        "                    Ok(Some(made)) => {\n                        claim.let_go(false).await;",
        "                    Ok(Some(made)) => {\n                        claim.let_go(true).await;",
    )],
    # A named ask met by a backup under way is a conflict.
    "backing-up-stays-conflict": [(
        BACKING,
        "                    Some(Named { id, .. }) => NodeError::BackingUpAgain {\n                        tenant: tenant.clone(),\n                        request: id,\n                    },\n",
        "                    Some(_) => NodeError::BackingUp(tenant.clone()),\n",
    )],
    # What was asked is not compared.
    "digest-ignored": [(
        BACKING,
        "            Some(made) if made.request.as_ref() == Some(named) => Ok(Some(made)),\n",
        "            Some(made) if true => Ok(Some(made)),\n",
    )],
    # The day a name answers for is not applied.
    "window-not-applied": [(
        STORAGE,
        "                && since.is_none_or(|since| backup.taken_at >= since)\n",
        "                && true\n",
    )],
    # Every record is read, not the last day's.
    "old-records-read": [(
        STORAGE,
        "        let keyed = since.map(|since| since.trunc_subsecs(3));\n",
        "        let keyed = None::<DateTime<Utc>>;\n",
    )],
    # The client sends no name.
    "client-no-name": [(
        CLIENT,
        "                Kind::Write(name),\n                Method::POST,\n",
        "                Kind::Repeatable,\n                Method::POST,\n",
    )],
    # The client's asks again spend its tries.
    "client-spends-tries": [(
        CLIENT,
        "                                schedule.spare();\n                                spared = true;\n",
        "                                spared = true;\n",
    )],
    # Any unavailable answer with a wait is a backup to ask again.
    "client-waits-on-any": [(
        CLIENT,
        "message.contains(&name.to_string())",
        "{ let _ = &name; true }",
    )],
}

change = sys.argv[1]
for path, old, new in CHANGES[change]:
    text = open(path).read()
    assert text.count(old) == 1, (change, path, old, text.count(old))
    open(path, "w").write(text.replace(old, new))
