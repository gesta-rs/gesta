use super::*;

/// Follow the one containing range. Admission already checked the children's
/// inclusive minima, disjoint ranges, maximum depth and semantic role.
pub(in super::super) fn lookup(
    objects: &Objects<'_, impl Sql>,
    kind: &str,
    root: &Json,
    key: &str,
) -> Result<Option<Json>> {
    let Some(root) = root.as_str() else { return Ok(None) };
    Ok(objects.entry(kind, root, key)?)
}

fn invalid() -> Failure {
    conflict("stale_owner")
}

pub(in super::super) fn validate_delta(
    sql: &impl Sql,
    ck: &Json,
    m: &Json,
    entry: &Json,
) -> Result<()> {
    let stage = ck["stage"].as_str().ok_or_else(corrupt)?;
    let op = ck["operation"].as_str().ok_or_else(corrupt)?;
    let objects = Objects::open(sql, stage)?;
    let projected = objects
        .entry("head", m["candidate_head"].as_str().ok_or_else(corrupt)?, "")?
        .ok_or_else(corrupt)?;
    let roots = &projected;
    let key = entry["key"].as_str().ok_or_else(corrupt)?;
    let value = &entry["value"];
    let before = &value["before"];
    let after = &value["after"];
    let claim = if after.is_null() { before } else { after };
    let affected = lookup(&objects, "affected", &ck["affected"], key)?.ok_or_else(invalid)?;
    if affected.get("value") != claim.get("owner_generation") {
        return Err(invalid());
    }
    let owner = lookup(&objects, "ownership", &roots["ownership"], key)?;
    let resource = lookup(&objects, "resources", &roots["resources"], key)?;
    if owner.as_ref().and_then(|e| e.get("value")) != after.get("owner_generation")
        || resource.is_some() == after.is_null()
    {
        return Err(invalid());
    }
    if !after.is_null() && after["operation"] != op {
        return Err(invalid());
    }
    let prior = objects.entry("head", ck["predecessor_head"].as_str().ok_or_else(corrupt)?, "")?;
    let prior_root = prior.as_ref().and_then(|v| v.get("evidence")).unwrap_or(&Json::Null);
    for (owner, root) in [(before, prior_root), (after, &roots["evidence"])] {
        if owner.is_null() {
            continue;
        }
        for copy in owner["instances"].as_array().ok_or_else(corrupt)? {
            let evidence = copy["evidence"].as_str().ok_or_else(corrupt)?;
            let slot = lookup(&objects, "evidence_index", root, evidence)?.ok_or_else(invalid)?;
            let pinned = lookup(&objects, "evidence_index", &ck["evidence_root"], evidence)?;
            if pinned.as_ref() != Some(&slot) {
                return Err(conflict("missing_evidence"));
            }
        }
    }
    let disposition = &value["disposition"];
    if before.is_null() {
        let rows=sql.query("SELECT instance,token FROM v2_declarations WHERE resource=?1 AND operation=?2 AND confirmed=1 AND status='reserved'",&[Value::text(key),Value::text(op)])?;
        let Some([Value::Text(instance), Value::Text(token)]) = rows.first().map(Vec::as_slice)
        else {
            return Err(invalid());
        };
        if !disposition.is_null() || after["type"] != *token || after["owner_generation"] != 1 {
            return Err(invalid());
        }
        if after["kind"] == "provider"
            && (after["instances"].as_array().map(Vec::len) != Some(1)
                || after.pointer("/instances/0/id").and_then(Json::as_str) != Some(instance))
        {
            return Err(invalid());
        }
        return Ok(());
    }
    // A sealed resource rewrite is not proof of deletion. Require the exact
    // frozen copy, its activated claim, and the dispatch that disposed of it.
    let rows=sql.query("SELECT d.action,d.instance,d.dispatch,p.delta FROM v2_dispatches d
        JOIN v2_declarations c ON c.resource=d.resource AND c.status='published' AND c.confirmed=1
        JOIN v2_published_members p ON p.operation=c.operation AND p.resource=c.resource
        WHERE d.operation=?1 AND d.resource=?2 AND d.action IN ('delete','cleanup','retain','replace_delete_first','replace_create_first')",
        &[Value::text(op),Value::text(key)])?;
    let Some([Value::Text(action), Value::Text(instance), Value::Text(dispatch), delta]) =
        rows.first().map(Vec::as_slice)
    else {
        if !disposition.is_null() || after.is_null() {
            return Err(invalid());
        }
        return Ok(());
    };
    let original: Json = storage::decode(delta)?;
    let copies = before["instances"].as_array().ok_or_else(invalid)?;
    if original.get("after") != Some(before)
        || rows.len() != 1
        || !after.is_null()
            && ["owner_generation", "kind", "type", "stage", "resource"]
                .iter()
                .any(|k| before[*k] != after[*k])
    {
        return Err(invalid());
    }
    if matches!(action.as_str(), "replace_create_first" | "replace_delete_first") {
        let keep = action == "replace_create_first";
        let next = after["instances"].as_array().ok_or_else(invalid)?;
        let (current, old) = next.split_first().ok_or_else(invalid)?;
        let new = current["id"].as_str().ok_or_else(invalid)?;
        let creation = if keep { "replace_create_first" } else { "create_replacement" };
        if old!=copies.get(usize::from(!keep)..).ok_or_else(invalid)?
            || copies.iter().any(|c|c["id"]==new || c["evidence"]==current["evidence"])
            || sql.query("SELECT 1 FROM v2_replacements r JOIN v2_dispatches d USING(operation,resource,instance)
                JOIN v2_journal j ON j.operation=d.operation AND j.dispatch=d.dispatch
                WHERE r.operation=?1 AND r.resource=?2 AND r.instance=?3 AND r.confirmed=1 AND d.action=?4
                AND json_extract(CAST(j.entry AS TEXT),'$.outcome')='observed'",
                &[Value::text(op),Value::text(key),Value::text(new),Value::text(creation)])?.is_empty(){
            return Err(invalid());
        }
        if keep {
            return if disposition.is_null() { Ok(()) } else { Err(invalid()) };
        }
        if before.pointer("/instances/0/id").and_then(Json::as_str) != Some(instance) {
            return Err(invalid());
        }
    }
    let copy = copies.iter().find(|c| c["id"] == *instance).ok_or_else(invalid)?;
    let evidence = copy["evidence"].as_str().ok_or_else(invalid)?;
    let journal_only = action == "cleanup" && disposition.is_null();
    if (!journal_only && disposition["instance"] != *instance)
        || lookup(&objects, "evidence_index", &roots["evidence"], evidence)?.is_some()
    {
        return Err(invalid());
    }
    match action.as_str() {
        "delete" if !after.is_null() || copies.len() != 1 => return Err(invalid()),
        "retain" if after.is_null() => {
            if copies.len() != 1 {
                return Err(invalid());
            }
        }
        "cleanup" | "retain" => {
            let remaining = after["instances"].as_array().ok_or_else(invalid)?;
            if copies.first() == Some(copy)
                || !remaining.iter().eq(copies.iter().filter(|c| c["id"] != *instance))
            {
                return Err(invalid());
            }
        }
        _ => {}
    }
    if action == "retain" {
        if disposition["action"] != "retained"
            || disposition["evidence"] != evidence
            || disposition["stage"] != stage
            || disposition["operation"] != op
            || disposition["resource"] != key
        {
            return Err(invalid());
        }
    } else {
        let slot = journal::load(sql, op, dispatch)?.ok_or_else(invalid)?;
        let expected = if action == "replace_delete_first" { "deleted_prior" } else { "deleted" };
        if (!journal_only
            && (disposition["dispatch"] != *dispatch || disposition["action"] != "deleted"))
            || slot.get("resource").and_then(Json::as_str) != Some(key)
            || slot.get("outcome").and_then(Json::as_str) != Some(expected)
        {
            return Err(invalid());
        }
    }
    Ok(())
}
