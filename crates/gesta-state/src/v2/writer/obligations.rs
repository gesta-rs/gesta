//! An obligations proposal must describe the whole live journal, including
//! dispatches that never started because a prerequisite definitively failed.
use super::*;
use crate::sql::Value;
use serde_json::Value as Json;

#[cfg(test)]
mod tests;

fn corrupt() -> SqlError {
    SqlError("invalid obligations index".into())
}

fn schema(sql: &impl Sql) -> Result<()> {
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_obligations (
         operation TEXT NOT NULL, resource TEXT NOT NULL, entry TEXT NOT NULL,
         PRIMARY KEY(operation,resource))",
        &[],
    )?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_prerequisites ON v2_dispatches(operation,requires_id)",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_blockers (
         operation TEXT NOT NULL, dispatch TEXT NOT NULL, parent TEXT NOT NULL,
         PRIMARY KEY(operation,dispatch))",
        &[],
    )?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_blocked_children ON v2_blockers(operation,parent)",
        &[],
    )?;
    Ok(())
}

// Multi-parent dispatch ids commit to the full sorted list in the sealed
// approval. The stage needs only the selected edge after checking its opening.
// The enclosing transaction rolls this back if the complete CAS fails.
fn prove_edges(sql: &impl Sql, op: &str, proofs: &Json) -> Result<()> {
    let proofs = proofs.as_object().filter(|p| !p.is_empty()).ok_or_else(bad_request)?;
    for (id, proof) in proofs {
        let Some([Json::String(parent), Json::Array(deps)]) = proof.as_array().map(Vec::as_slice)
        else {
            return Err(bad_request());
        };
        if !work::valid(id)
            || !(2..=256).contains(&deps.len())
            || !deps.iter().all(|d| d.as_str().is_some_and(|s| s != id && work::valid(s)))
            || !deps.is_sorted_by(|a, b| a.as_str() < b.as_str())
            || !deps.iter().skip(1).any(|d| d == parent.as_str())
        {
            return Err(bad_request());
        }
        let rows = sql.query(
            "SELECT d.resource,d.instance,d.action,d.requires_id FROM v2_dispatches d
             WHERE d.operation=?1 AND d.dispatch=?2
             AND NOT EXISTS (SELECT 1 FROM v2_journal j WHERE j.operation=?1 AND j.dispatch=?2)
             AND NOT EXISTS (SELECT 1 FROM v2_resolutions r WHERE r.operation=?1 AND r.dispatch=?2
                AND json_extract(r.entry,'$.mode')!='blocked' AND d.action!='retain')
             AND NOT EXISTS (SELECT 1 FROM json_each(?3) p WHERE NOT EXISTS (
                SELECT 1 FROM v2_dispatches t WHERE t.operation=?1 AND t.dispatch=p.value))",
            &[Value::text(op), Value::text(id), Value::Text(proof[1].to_string())],
        )?;
        let Some(
            [Value::Text(resource), Value::Text(instance), Value::Text(action), Value::Text(first)],
        ) = rows.first().map(Vec::as_slice)
        else {
            return Err(conflict("incomplete"));
        };
        let bytes =
            serde_json::to_vec(&("gesta-prerequisites-v1", op, resource, instance, action, deps))
                .map_err(|_| bad_request())?;
        if deps.first().and_then(Json::as_str) != Some(first.as_str())
            || crate::v2::objects::digest(&bytes).get(..32) != Some(id.as_str())
        {
            return Err(conflict("incomplete"));
        }
        sql.exec(
            "INSERT OR REPLACE INTO v2_blockers(operation,dispatch,parent) VALUES(?1,?2,?3)",
            &[Value::text(op), Value::text(id), Value::text(parent)],
        )?;
    }
    Ok(())
}

// Walk only from definitive failures. A missing slot, an unknown outcome or
// a cycle cannot supply the first failure. Completed no-call work is not blocked.
fn validate(sql: &impl Sql, op: &str, entries: &[Json]) -> Result<Vec<(String, String)>> {
    let rows = sql.query(
        "WITH RECURSIVE outstanding(dispatch,reason) AS (
           SELECT dispatch,json_extract(entry,'$.outcome') FROM v2_journal
           WHERE operation=?1 AND json_extract(entry,'$.outcome') IN ('pending','unknown','failed')
           UNION
           SELECT d.dispatch,'blocked' FROM outstanding p JOIN v2_dispatches d
             ON d.operation=?1 AND d.requires_id=p.dispatch
           WHERE p.reason IN ('failed','blocked') AND NOT EXISTS (
             SELECT 1 FROM v2_journal j WHERE j.operation=?1 AND j.dispatch=d.dispatch)
             AND NOT EXISTS (SELECT 1 FROM v2_resolutions r WHERE r.operation=?1 AND r.dispatch=d.dispatch
                AND json_extract(r.entry,'$.mode')='satisfied')
             AND NOT EXISTS (SELECT 1 FROM v2_blockers b WHERE b.operation=?1 AND b.dispatch=d.dispatch)
           UNION
           SELECT b.dispatch,'blocked' FROM outstanding p JOIN v2_blockers b
             ON b.operation=?1 AND b.parent=p.dispatch
           WHERE p.reason IN ('failed','blocked') AND NOT EXISTS (
             SELECT 1 FROM v2_journal j WHERE j.operation=?1 AND j.dispatch=b.dispatch)
         )
         SELECT d.resource,d.dispatch,coalesce(o.reason,'missing'),d.action,d.instance,d.intent,r.entry
         FROM v2_effective_dispatches d
         LEFT JOIN outstanding o ON o.dispatch=d.dispatch
         LEFT JOIN v2_resolutions r ON r.operation=?1 AND r.dispatch=d.dispatch
         WHERE d.operation=?1 AND (o.reason IS NOT NULL OR (
            NOT EXISTS (SELECT 1 FROM v2_journal j WHERE j.operation=?1 AND j.dispatch=d.dispatch)
            AND (r.entry IS NULL OR (json_extract(r.entry,'$.mode')!='satisfied'
                AND NOT (json_extract(r.entry,'$.mode')='approved' AND json_extract(r.entry,'$.action')='retain')))))
         ORDER BY d.resource,d.dispatch LIMIT ?2",
        &[Value::text(op), Value::int(entries.len() as u64 + 1)],
    )?;
    if rows.len() != entries.len() {
        return Err(conflict("incomplete"));
    }
    let mut blocked = Vec::new();
    for (row, proposed) in rows.iter().zip(entries) {
        let [
            Value::Text(resource),
            Value::Text(dispatch),
            Value::Text(reason),
            Value::Text(action),
            Value::Text(instance),
            Value::Text(intent),
            resolution,
        ] = row.as_slice()
        else {
            return Err(corrupt().into());
        };
        if matches!(reason.as_str(), "pending" | "missing") {
            return Err(conflict("incomplete"));
        }
        let key = (reason != "blocked").then_some(dispatch);
        if *proposed != json!({"key":resource,"value":{"dispatch":key,"reason":reason}}) {
            return Err(conflict("incomplete"));
        }
        if reason == "blocked" {
            let value =
                json!({"mode":"blocked","action":action,"instance":instance,"intent":intent})
                    .to_string();
            match resolution {
                Value::Null => blocked.push((dispatch.clone(), value)),
                Value::Text(prior) if *prior == value => (),
                Value::Text(prior) if action == "retain" => {
                    let approved: Json = serde_json::from_str(prior).map_err(|_| corrupt())?;
                    if approved
                        != json!({"mode":"approved","action":action,"instance":instance,"intent":intent})
                    {
                        return Err(conflict("resolution_conflict"));
                    }
                    blocked.push((dispatch.clone(), value));
                }
                _ => return Err(conflict("resolution_conflict")),
            }
        }
    }
    Ok(blocked)
}

pub(super) fn settled(sql: &impl Sql, op: &str, ck: &Json) -> Result<()> {
    let key = [Value::text(op)];
    let refused = !sql.query(
        "SELECT 1 FROM v2_resolutions WHERE operation=?1 AND json_extract(entry,'$.mode') IN ('refused','blocked') LIMIT 1",
        &key,
    )?.is_empty();
    if refused != (ck["result"] == "partial") {
        return Err(conflict("incomplete"));
    }
    if !refused {
        return Ok(());
    }
    schema(sql)?;
    // The journal may have advanced since the last obligations CAS. Matching
    // the header alone cannot prove an old unknown was removed.
    let rows =
        sql.query("SELECT entry FROM v2_obligations WHERE operation=?1 ORDER BY resource", &key)?;
    let entries = rows
        .iter()
        .map(|row| {
            let text = row.first().and_then(Value::as_str).ok_or_else(corrupt)?;
            serde_json::from_str(text).map_err(|_| corrupt())
        })
        .collect::<std::result::Result<Vec<Json>, _>>()?;
    if journal::obligations_root(&entries)? != ck["obligations_root"]
        || !validate(sql, op, &entries)?.is_empty()
        || !sql
            .query(
                "SELECT 1 FROM v2_obligations o JOIN v2_declarations d USING(operation,resource)
             WHERE o.operation=?1 AND d.status='reserved' LIMIT 1",
                &key,
            )?
            .is_empty()
    {
        return Err(conflict("incomplete"));
    }
    Ok(())
}

pub(super) fn replace(sql: &impl Sql, grant: &Grant, body: &Json, fresh: bool) -> Result<Response> {
    let op = body["operation"].as_str().ok_or_else(bad_request)?;
    let mut header = operation::load(sql, grant, op)?;
    // A pending request receipt pins the exact CAS arguments. The stage
    // already committed the root, but a retirement answer may have been lost.
    if !fresh {
        return claim::unused::resume(
            sql,
            grant,
            op,
            header.get("obligations_root").and_then(Json::as_str).ok_or_else(corrupt)?,
        );
    }
    if body.get("phase") != header.get("phase")
        || body.get("expected_journal") != header.get("journal_root")
        || body.get("expected_root") != header.get("obligations_root")
    {
        return Err(conflict("stale_obligations"));
    }
    if !matches!(header.get("phase").and_then(Json::as_str), Some("applying" | "recovering")) {
        return Err(conflict("invalid_phase"));
    }
    let entries = body["entries"].as_array().ok_or_else(bad_request)?;
    let proofs = body.get("proofs");
    if body.as_object().map(|b| b.len()) != Some(6 + usize::from(proofs.is_some()))
        || !entries.is_sorted_by(|a, b| a["key"].as_str() < b["key"].as_str())
    {
        return Err(bad_request());
    }
    journal::schema(sql)?;
    schema(sql)?;
    if let Some(proofs) = proofs {
        prove_edges(sql, op, proofs)?;
    }
    let blocked = validate(sql, op, entries)?;
    let root = journal::obligations_root(entries)?;
    let settled = !entries.is_empty()
        && entries
            .iter()
            .all(|e| e.pointer("/value/reason").and_then(Json::as_str) != Some("unknown"));
    if settled {
        claim::schema(sql)?;
    }
    let operation = Value::text(op);
    if !blocked.is_empty() {
        for (dispatch, entry) in blocked {
            sql.exec(
                "INSERT OR REPLACE INTO v2_resolutions(operation,dispatch,entry) VALUES(?1,?2,?3)",
                &[operation.clone(), Value::Text(dispatch), Value::Text(entry)],
            )?;
        }
        *header.get_mut("resolution_root").ok_or_else(corrupt)? = journal::resolutions(sql, op)?;
    }
    sql.exec("DELETE FROM v2_obligations WHERE operation=?1", std::slice::from_ref(&operation))?;
    for entry in entries {
        sql.exec(
            "INSERT INTO v2_obligations(operation,resource,entry) VALUES(?1,?2,?3)",
            &[
                operation.clone(),
                Value::text(entry["key"].as_str().ok_or_else(corrupt)?),
                Value::Text(entry.to_string()),
            ],
        )?;
    }
    *header.get_mut("obligations_root").ok_or_else(corrupt)? = root;
    operation::save(sql, &header)?;
    if settled {
        return claim::unused::resume(
            sql,
            grant,
            op,
            header.get("obligations_root").and_then(Json::as_str).ok_or_else(corrupt)?,
        );
    }
    Ok(Response::json(200, &json!({"root":header.get("obligations_root")})))
}
