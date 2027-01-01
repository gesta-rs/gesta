use super::*;
use crate::sql::Value;
use serde_json::Value as Json;
use std::collections::BTreeSet;

fn corrupt() -> SqlError {
    SqlError("invalid dirty state".into())
}

pub(super) fn schema(sql: &impl Sql) -> Result<()> {
    sql.exec("CREATE TABLE IF NOT EXISTS v2_dirty_members(operation TEXT NOT NULL,resource TEXT NOT NULL,generation INTEGER NOT NULL,PRIMARY KEY(operation,resource))",&[])?;
    crate::v2::objects::retention::meter(sql, "v2_dirty_members")?;
    Ok(())
}

pub(super) fn mark(
    sql: &impl Sql,
    grant: &Grant,
    body: &Json,
    owners: &claim::existing::Owners,
) -> Result<Response> {
    let expected =
        body.get("expected_generation").and_then(Json::as_u64).ok_or_else(bad_request)?;
    let operation = body.get("operation").and_then(Json::as_str).ok_or_else(bad_request)?;
    let supplied = body.get("root").ok_or_else(bad_request)?;
    let add = body.get("members").and_then(Json::as_array).ok_or_else(bad_request)?;
    if body.as_object().map(|m| m.len()) != Some(5)
        || add.len() > 256
        || !add.is_sorted_by(|a, b| a.as_str() < b.as_str())
    {
        return Err(bad_request());
    }
    let mut header = operation::load(sql, grant, operation)?;
    match header.get("phase").and_then(Json::as_str) {
        Some("reserved" | "applying") => (),
        Some("recovering") if grant.mode == Mode::RecoveryOnly => (),
        Some("opening" | "ready" | "frozen") => return Err(conflict("bounds_pending")),
        _ => return Err(conflict("reserved")),
    }
    let dirty = header.get("dirty").ok_or_else(corrupt)?;
    let generation = dirty.get("generation").and_then(Json::as_u64).ok_or_else(corrupt)?;
    let root = dirty.get("root").ok_or_else(corrupt)?;
    let stale = || conflict("stale_dirty");
    let replay = expected.checked_add(1) == Some(generation) && root == supplied;
    if generation != expected && !replay {
        return Err(stale());
    }
    if !replay && grant.mode != Mode::Active && add.is_empty() {
        return Err(conflict("recovery_only"));
    }
    claim::schema(sql)?;
    schema(sql)?;
    let op = Value::text(operation);
    let prior = sql.query(
        "SELECT resource FROM v2_dirty_members WHERE operation=?1 ORDER BY resource",
        std::slice::from_ref(&op),
    )?;
    let mut members = BTreeSet::new();
    for row in &prior {
        members.insert(row.first().and_then(Value::as_str).ok_or_else(corrupt)?);
    }
    let mut inserts = Vec::with_capacity(add.len());
    let mut retained = Vec::new();
    for value in add {
        let id = value.as_str().filter(|id| work::valid(id)).ok_or_else(bad_request)?;
        if !members.insert(id) {
            continue;
        }
        if replay {
            return Err(stale());
        }
        if grant.mode!=Mode::Active && sql.query("SELECT 1 FROM v2_effective_dispatches WHERE operation=?1 AND resource=?2 AND reduced=1 AND action='update'",
            &[Value::text(operation),Value::text(id)])?.is_empty(){return Err(conflict("recovery_only"));}
        if sql.query("SELECT 1 FROM v2_declarations d JOIN v2_dispatches p ON p.resource=d.resource
            WHERE d.resource=?1 AND p.operation=?2 AND (d.status='published' OR (d.operation=?2 AND d.status='reserved' AND d.confirmed=1)) LIMIT 1",
            &[Value::text(id),Value::text(operation)])?.is_empty(){return Err(conflict("stale_owner"))}
        for row in sql.query("SELECT dispatch,instance,intent,action FROM v2_effective_dispatches WHERE operation=?1 AND resource=?2
            AND action IN ('update','retain','delete','cleanup','replace_create_first','replace_delete_first','create_replacement','noop')",
            &[Value::text(operation), Value::text(id)])? {
            let [Value::Text(dispatch),Value::Text(instance),Value::Text(intent),Value::Text(action)]=<[Value;4]>::try_from(row).map_err(|_|corrupt())? else {return Err(corrupt().into())};
            if action=="noop"{return Err(conflict("resolution_conflict"));}
            owners.check_copy(sql,&header,id,&instance,&action)?;
            if matches!(action.as_str(),"replace_create_first"|"create_replacement"){
                claim::replacement(sql,operation,id,&instance)?;
            }
            // Retention is an approved no-call disposition. Resolve it as
            // part of the dirty mark, without inventing a provider journal.
            if action=="retain" {
                retained.push((dispatch,json!({"action":action,"instance":instance,"intent":intent,"mode":"approved"})));
            }
        }
        inserts.push(id);
    }
    if replay {
        return Ok(Response::json(200, dirty));
    }
    if inserts.is_empty()
        && (!add.is_empty()
            || !members.is_empty()
            || header.get("phase").and_then(Json::as_str) != Some("reserved"))
    {
        return Err(stale());
    }
    let computed = journal::root(members.into_iter().map(|id| (id, Json::Bool(true))))?;
    if computed != *supplied {
        return Err(stale());
    }
    let next = next(generation)?;
    let mark = json!({"generation":next,"root":computed});
    let fields = header.as_object_mut().ok_or_else(corrupt)?;
    if grant.mode == Mode::Active {
        fields.insert("phase".into(), json!("applying"));
    }
    fields.insert("dirty".into(), mark.clone());
    let value = computed.as_str().map_or(Value::Null, Value::text);
    if sql.query("UPDATE v2_dirty SET generation=?2,root=?3 WHERE stage=?1 AND generation=?4 RETURNING generation",&[Value::text(&grant.fence.stage),Value::int(next),value,Value::int(generation)])?.is_empty(){return Err(stale())}
    for id in inserts {
        sql.exec(
            "INSERT INTO v2_dirty_members(operation,resource,generation) VALUES (?1,?2,?3)",
            &[Value::text(operation), Value::text(id), Value::int(next)],
        )?;
    }
    if !retained.is_empty() {
        journal::schema(sql)?;
        for (dispatch, entry) in retained {
            sql.exec(
                "INSERT INTO v2_resolutions(operation,dispatch,entry) VALUES(?1,?2,?3)",
                &[Value::text(operation), Value::Text(dispatch), Value::Text(entry.to_string())],
            )?;
        }
        fields.insert("resolution_root".into(), journal::resolutions(sql, operation)?);
    }
    operation::save(sql, &header)?;
    Ok(Response::json(200, &mark))
}
