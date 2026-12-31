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
    if before.is_null() {
        let rows=sql.query("SELECT instance,token FROM v2_declarations WHERE resource=?1 AND operation=?2 AND confirmed=1 AND status='reserved'",&[Value::text(key),Value::text(op)])?;
        let Some([Value::Text(instance), Value::Text(token)]) = rows.first().map(Vec::as_slice)
        else {
            return Err(invalid());
        };
        if after["type"] != *token || after["owner_generation"] != 1 {
            return Err(invalid());
        }
        if after["kind"] == "provider"
            && (after["instances"].as_array().map(Vec::len) != Some(1)
                || after.pointer("/instances/0/id").and_then(Json::as_str) != Some(instance))
        {
            return Err(invalid());
        }
    }
    if let Some(dispatch) = value.pointer("/disposition/dispatch").and_then(Json::as_str) {
        let slot = journal::load(sql, op, dispatch)?.ok_or_else(invalid)?;
        if slot.get("resource").and_then(Json::as_str) != Some(key)
            || !matches!(
                slot.get("outcome").and_then(Json::as_str),
                Some("deleted" | "deleted_prior")
            )
        {
            return Err(invalid());
        }
    }
    Ok(())
}
