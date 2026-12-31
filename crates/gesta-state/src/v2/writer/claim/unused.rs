//! The stage derives release work from the settled operation. Retire the global
//! claim before freeing its typed key. Neither side accepts a client receipt.
use super::*;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(in super::super) struct Unused {
    pub(in super::super) operation: String,
    resource: String,
    instance: String,
    // Only a partial publication needs the dispatch and obligations proof.
    #[serde(flatten)]
    obligation: Option<Obligation>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Obligation {
    dispatch: String,
    root: String,
}

fn corrupt() -> SqlError {
    SqlError("invalid unused claim".into())
}

fn debit(sql: &impl Sql, stage: &str) -> Result<()> {
    if sql
        .query(
            "UPDATE v2_writer_work SET reservations=reservations-1
                  WHERE stage=?1 AND reservations>0 RETURNING 1",
            &[Value::text(stage)],
        )?
        .is_empty()
    {
        return Err(corrupt().into());
    }
    Ok(())
}

fn next_unused(sql: &impl Sql, op: &str, root: &str) -> Result<Option<Unused>> {
    let rows = sql.query(
        "SELECT d.resource,d.dispatch,d.instance FROM v2_dispatches d
         JOIN v2_declarations c USING(operation,resource,instance)
         JOIN v2_resolutions r USING(operation,dispatch)
         JOIN v2_obligations o USING(operation,resource)
         LEFT JOIN v2_journal j USING(operation,dispatch)
         WHERE d.operation=?1 AND d.action='create' AND c.status='reserved' AND (
           (json_extract(o.entry,'$.value.dispatch')=d.dispatch AND
            json_extract(o.entry,'$.value.reason')='failed' AND
            json_extract(r.entry,'$.mode')='refused' AND json_extract(j.entry,'$.outcome')='failed') OR
           (json_extract(o.entry,'$.value.reason')='blocked' AND
            json_extract(r.entry,'$.mode')='blocked' AND j.dispatch IS NULL))
         ORDER BY d.dispatch LIMIT 1", &[Value::text(op)])?;
    let Some(row) = rows.first() else { return Ok(None) };
    let [Value::Text(resource), Value::Text(dispatch), Value::Text(instance)] = row.as_slice()
    else {
        return Err(corrupt().into());
    };
    Ok(Some(Unused {
        operation: op.into(),
        resource: resource.clone(),
        instance: instance.clone(),
        obligation: Some(Obligation { dispatch: dispatch.clone(), root: root.into() }),
    }))
}

fn provisional(sql: &impl Sql, op: &str) -> Result<Option<Unused>> {
    let rows=sql.query("SELECT resource,instance FROM v2_declarations WHERE operation=?1 AND status='reserved' ORDER BY depth DESC,resource LIMIT 1",&[Value::text(op)])?;
    let Some(row) = rows.first() else { return Ok(None) };
    let [Value::Text(resource), Value::Text(instance)] = row.as_slice() else {
        return Err(corrupt().into());
    };
    Ok(Some(Unused {
        operation: op.into(),
        resource: resource.clone(),
        instance: instance.clone(),
        obligation: None,
    }))
}

pub(in super::super) fn abort(sql: &impl Sql, grant: &Grant, op: &str) -> Result<Response> {
    schema(sql)?;
    if let Some(claim) = provisional(sql, op)? {
        return Ok(send(None, Action::Retire { grant: grant.clone(), claim }));
    }
    Ok(Response::json(200, &json!({"operation":op,"phase":"aborting"})))
}

pub(in super::super) fn resume(
    sql: &impl Sql,
    grant: &Grant,
    op: &str,
    root: &str,
) -> Result<Response> {
    if let Some(claim) = next_unused(sql, op, root)? {
        return Ok(send(None, Action::Retire { grant: grant.clone(), claim }));
    }
    let reply = Response::json(200, &json!({"root":root}));
    sql.exec("UPDATE v2_work_requests SET response=?2 WHERE operation=?1 AND path='obligations' AND response IS NULL",
        &[Value::text(op), Value::Blob(reply.body.clone())])?;
    Ok(reply)
}

pub(in super::super) fn retire(sql: &impl Sql, grant: &Grant, claim: &Unused) -> Result<Response> {
    let stage = &grant.fence.stage;
    let locator = current(sql, &grant.fence)?.binding.locator;
    capacity::require_admitted(sql, grant, &claim.operation)?;
    registry_schema(sql)?;
    let key = Value::text(&claim.resource);
    let rows = sql.query(
        "SELECT receipt FROM v2_unused_claims WHERE resource=?1",
        std::slice::from_ref(&key),
    )?;
    if let Some(row) = rows.first() {
        let prior: Unused = storage::decode(row.first().ok_or_else(corrupt)?)?;
        if prior.operation != claim.operation
            || prior.instance != claim.instance
            || prior.resource != claim.resource
            || (claim.obligation.is_some() && prior.obligation != claim.obligation)
        {
            return Err(conflict("reservation_mismatch"));
        }
    } else {
        if shadow::current_owner(sql, stage, &claim.resource)?.is_some() {
            return Err(conflict("stale_owner"));
        }
        let args =
            [key, Value::text(stage), Value::text(&claim.operation), Value::text(&claim.instance)];
        // A blocked reservation can still be in flight. Its tombstone must
        // fence a delayed first delivery as well as an already existing row.
        if !sql
            .query(
                "SELECT 1 FROM v2_claims WHERE resource=?1 AND NOT
            (stage=?2 AND operation=?3 AND instance=?4 AND status='reserved')",
                &args,
            )?
            .is_empty()
        {
            return Err(conflict("reservation_mismatch"));
        }
        if !sql
            .query(
                "DELETE FROM v2_claims WHERE resource=?1 AND stage=?2 AND operation=?3
                      AND instance=?4 AND status='reserved' RETURNING 1",
                &args,
            )?
            .is_empty()
        {
            super::retire_reservation(sql, stage, &claim.operation)?;
        }
        sql.exec(
            "INSERT INTO v2_unused_claims VALUES(?1,?2)",
            &[Value::text(&claim.resource), storage::encode(claim)?],
        )?;
    }
    Ok(send(Some(&locator), Action::Retired { grant: grant.clone(), claim: claim.clone() }))
}

pub(in super::super) fn confirm(sql: &impl Sql, grant: &Grant, claim: &Unused) -> Result<Response> {
    let op = &claim.operation;
    let header = operation::load(sql, grant, op)?;
    let phase = header.get("phase").and_then(Json::as_str);
    let expected = if let Some(Obligation { root, .. }) = &claim.obligation {
        if header.get("obligations_root").and_then(Json::as_str) != Some(root)
            || phase != Some("recovering")
        {
            return Err(conflict("stale_obligations"));
        }
        next_unused(sql, op, root)?
    } else {
        if phase != Some("aborting") {
            return Err(conflict("invalid_phase"));
        }
        provisional(sql, op)?
    };
    let key = [Value::text(&claim.resource), Value::text(op)];
    if sql.query("SELECT 1 FROM v2_retired WHERE resource=?1 AND operation=?2", &key)?.is_empty() {
        if expected.as_ref() != Some(claim) {
            return Err(conflict("ack_mismatch"));
        }
        sql.exec("INSERT INTO v2_retired(resource,operation) VALUES(?1,?2)", &key)?;
        let [resource, operation] = key;
        sql.exec("DELETE FROM v2_declarations WHERE resource=?1 AND operation=?2 AND instance=?3 AND status='reserved'",
            &[resource,operation,Value::text(&claim.instance)])?;
        debit(sql, &grant.fence.stage)?;
    }
    match &claim.obligation {
        Some(Obligation { root, .. }) => resume(sql, grant, op, root),
        None => abort(sql, grant, op),
    }
}
