//! Keep the approved plan immutable. A smaller dispatch takes effect only after
//! the registry has retired the proposed copy and the stage has confirmed it.
use super::*;
use crate::sql::Value;
use serde_json::Value as Json;

fn corrupt() -> SqlError {
    SqlError("invalid replacement reduction".into())
}
fn mismatch() -> Failure {
    conflict("ack_mismatch")
}
fn incompatible() -> Failure {
    conflict("resolution_conflict")
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum State {
    Pending,
    RegistryReleased,
    Confirmed,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Release {
    pub(super) operation: String,
    dispatch: String,
    resource: String,
    instance: String,
    intent: String,
    resolution_root: String,
    state: State,
}

fn schema(sql: &impl Sql) -> Result<()> {
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_reductions(operation TEXT NOT NULL,dispatch TEXT NOT NULL,
        resource TEXT NOT NULL,expected_root TEXT,entry TEXT NOT NULL,receipt BLOB NOT NULL,
        PRIMARY KEY(operation,dispatch),UNIQUE(operation,resource))",
        &[],
    )?;
    Ok(())
}

pub(super) fn project(sql: &impl Sql) -> Result<()> {
    schema(sql)?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_pending_reductions ON v2_reductions(operation)
        WHERE json_extract(CAST(receipt AS TEXT),'$.state')='pending'",
        &[],
    )?;
    sql.exec("CREATE UNIQUE INDEX IF NOT EXISTS v2_reduction_instances ON v2_reductions(operation,json_extract(CAST(receipt AS TEXT),'$.instance'))",&[])?;
    sql.exec("CREATE VIEW IF NOT EXISTS v2_effective_dispatches AS
        SELECT d.operation,d.dispatch,d.resource,d.intent,d.requires_id,
        coalesce(json_extract(r.entry,'$.action'),d.action) AS action,
        coalesce(json_extract(r.entry,'$.instance'),d.instance) AS instance,
        r.dispatch IS NOT NULL AS reduced FROM v2_dispatches d LEFT JOIN v2_reductions r USING(operation,dispatch)",&[])?;
    Ok(())
}

pub(super) fn ready(sql: &impl Sql, op: &str) -> Result<()> {
    schema(sql)?;
    if !sql.query("SELECT 1 FROM v2_reductions WHERE operation=?1 AND json_extract(CAST(receipt AS TEXT),'$.state')='pending' LIMIT 1",&[Value::text(op)])?.is_empty(){return Err(conflict("blocked"));}
    Ok(())
}

fn pending(mut receipt: Release) -> Response {
    receipt.state = State::Pending;
    Response::json(200, &json!({"root":receipt.resolution_root,"release":receipt}))
}

pub(super) fn resolve(sql: &impl Sql, grant: &Grant, body: &Json) -> Result<Response> {
    let op = body["operation"].as_str().ok_or_else(bad_request)?;
    let dispatch =
        body["dispatch"].as_str().filter(|id| work::valid(id)).ok_or_else(bad_request)?;
    let expected = body.get("expected_root").ok_or_else(bad_request)?;
    let entry = &body["resolution"];
    if body.as_object().map(|m| m.len()) != Some(6)
        || entry.as_object().map(|m| m.len()) != Some(4)
        || !(expected.is_null() || expected.as_str().is_some_and(|id| recovery::valid(id, 64)))
    {
        return Err(bad_request());
    }
    let mut header = operation::load(sql, grant, op)?;
    if header.get("plan_root") != body.get("plan_root") || body["plan_root"].is_null() {
        return Err(conflict("stale_plan"));
    }
    schema(sql)?;
    let key = [Value::text(op), Value::text(dispatch)];
    let previous = sql.query(
        "SELECT expected_root,entry,receipt FROM v2_reductions WHERE operation=?1 AND dispatch=?2",
        &key,
    )?;
    let root = expected.as_str().map_or(Value::Null, Value::text);
    let encoded = entry.to_string();
    if let Some([prior, Value::Text(saved), receipt]) = previous.first().map(Vec::as_slice) {
        if *prior != root || *saved != encoded {
            return Err(incompatible());
        }
        return Ok(pending(storage::decode(receipt)?));
    }
    if grant.mode != Mode::Active {
        return Err(conflict("recovery_only"));
    }
    if !matches!(header.get("phase").and_then(Json::as_str), Some("reserved" | "applying")) {
        return Err(incompatible());
    }
    if header.get("resolution_root") != Some(expected) {
        return Err(conflict("stale_journal"));
    }
    if !matches!(
        (entry["mode"].as_str(), entry["action"].as_str()),
        (Some("reduced"), Some("update")) | (Some("satisfied"), Some("noop"))
    ) {
        return Err(incompatible());
    }
    journal::schema(sql)?;
    claim::schema(sql)?;
    dirty::schema(sql)?;
    let rows=sql.query("SELECT d.resource,d.instance,d.intent,c.instance FROM v2_dispatches d
        JOIN v2_declarations c ON c.resource=d.resource AND c.status='published' AND c.confirmed=1
        JOIN v2_replacements p ON p.operation=d.operation AND p.resource=d.resource AND p.instance=d.instance AND p.confirmed=1
        WHERE d.operation=?1 AND d.dispatch=?2 AND d.action='replace_create_first'
        AND NOT EXISTS(SELECT 1 FROM v2_dirty_members WHERE operation=?1 AND resource=d.resource)
        AND NOT EXISTS(SELECT 1 FROM v2_resolutions WHERE operation=?1 AND dispatch=?2)
        AND NOT EXISTS(SELECT 1 FROM v2_journal WHERE operation=?1 AND dispatch=?2)", &key)?;
    let Some(
        [Value::Text(resource), Value::Text(instance), Value::Text(intent), Value::Text(current)],
    ) = rows.first().map(Vec::as_slice)
    else {
        return Err(incompatible());
    };
    if entry["intent"] != *intent || entry["instance"] != *current {
        return Err(incompatible());
    }
    sql.exec(
        "INSERT INTO v2_resolutions(operation,dispatch,entry) VALUES(?1,?2,?3)",
        &[Value::text(op), Value::text(dispatch), Value::text(&encoded)],
    )?;
    let index = journal::resolutions(sql, op)?;
    let receipt = Release {
        operation: op.into(),
        dispatch: dispatch.into(),
        resource: resource.clone(),
        instance: instance.clone(),
        intent: intent.clone(),
        resolution_root: index.as_str().ok_or_else(corrupt)?.into(),
        state: State::Pending,
    };
    sql.exec("INSERT INTO v2_reductions(operation,dispatch,resource,expected_root,entry,receipt) VALUES(?1,?2,?3,?4,?5,?6)",
        &[Value::text(op),Value::text(dispatch),Value::text(resource),root,Value::Text(encoded),storage::encode(&receipt)?])?;
    *header.get_mut("resolution_root").ok_or_else(corrupt)? = index;
    operation::save(sql, &header)?;
    Ok(pending(receipt))
}

fn released() -> Response {
    Response::json(200, &json!({"released":true}))
}

pub(super) fn release(sql: &impl Sql, grant: &Grant, body: &Json) -> Result<Response> {
    let op = body["operation"].as_str().ok_or_else(bad_request)?;
    let root = body["root"].as_str().ok_or_else(bad_request)?;
    let instance = body["instance"].as_str().ok_or_else(bad_request)?;
    if body.as_object().map(|m| m.len()) != Some(4) {
        return Err(bad_request());
    }
    operation::load(sql, grant, op)?;
    schema(sql)?;
    let rows=sql.query("SELECT receipt FROM v2_reductions WHERE operation=?1 AND json_extract(CAST(receipt AS TEXT),'$.instance')=?2",&[Value::text(op),Value::text(instance)])?;
    let receipt: Release =
        storage::decode(rows.first().and_then(|r| r.first()).ok_or_else(mismatch)?)?;
    if receipt.resolution_root != root {
        return Err(mismatch());
    }
    if receipt.state == State::Confirmed {
        return Ok(released());
    }
    Ok(send(None, Action::ReleaseInstance { grant: grant.clone(), receipt }))
}

fn debit(sql: &impl Sql, stage: &str) -> Result<()> {
    if sql.query("UPDATE v2_writer_work SET reservations=reservations-1 WHERE stage=?1 AND reservations>1 RETURNING 1",&[Value::text(stage)])?.is_empty(){return Err(corrupt().into());}
    Ok(())
}

pub(super) fn participant(
    sql: &impl Sql,
    grant: &Grant,
    stage_side: bool,
    r: &Release,
) -> Result<Response> {
    if grant.operation.as_deref().is_some_and(|op| op != r.operation) {
        return Err(mismatch());
    }
    let stage = &grant.fence.stage;
    let mut receipt = r.clone();
    if stage_side {
        let key = [Value::text(&r.operation), Value::text(&r.dispatch)];
        if r.state != State::RegistryReleased {
            return Err(mismatch());
        }
        operation::load(sql, grant, &r.operation)?;
        let rows = sql
            .query("SELECT receipt FROM v2_reductions WHERE operation=?1 AND dispatch=?2", &key)?;
        let stored: Release =
            storage::decode(rows.first().and_then(|row| row.first()).ok_or_else(mismatch)?)?;
        receipt.state = stored.state;
        if receipt != stored {
            return Err(mismatch());
        }
        if stored.state == State::Confirmed {
            return Ok(released());
        }
        receipt.state = State::Confirmed;
        if sql.query("DELETE FROM v2_replacements WHERE operation=?1 AND resource=?2 AND instance=?3 AND confirmed=1 RETURNING 1",
            &[Value::text(&r.operation),Value::text(&r.resource),Value::text(&r.instance)])?.is_empty(){return Err(mismatch());}
        debit(sql, stage)?;
        let [op, id] = key;
        sql.exec(
            "UPDATE v2_reductions SET receipt=?3 WHERE operation=?1 AND dispatch=?2",
            &[op, id, storage::encode(&receipt)?],
        )?;
        return Ok(released());
    }
    if r.state != State::Pending {
        return Err(mismatch());
    }
    let locator = current(sql, &grant.fence)?.binding.locator;
    receipt.state = State::RegistryReleased;
    let args = [Value::text(stage), Value::text(&r.operation), Value::text(&r.resource)];
    let rows = sql.query(
        "SELECT receipt FROM v2_released_instances WHERE stage=?1 AND operation=?2 AND resource=?3",
        &args,
    )?;
    if let Some(saved) = rows.first().and_then(|row| row.first()) {
        if storage::decode::<Release>(saved)? != receipt {
            return Err(mismatch());
        }
    } else {
        capacity::require_admitted(sql, grant, &r.operation)?;
        publication::open_gate(sql, stage)?;
        if sql.query("DELETE FROM v2_copy_claims WHERE stage=?1 AND operation=?2 AND resource=?3 AND instance=?4 AND status='create_first'
            AND EXISTS(SELECT 1 FROM v2_claims c WHERE c.stage=?1 AND c.resource=?3 AND c.instance=v2_copy_claims.prior AND c.status='installed') RETURNING 1",
            &[Value::text(stage),Value::text(&r.operation),Value::text(&r.resource),Value::text(&r.instance)])?.is_empty(){return Err(mismatch());}
        let [stage_id, op, resource] = args;
        sql.exec("INSERT INTO v2_released_instances(stage,operation,resource,receipt) VALUES(?1,?2,?3,?4)",&[stage_id,op,resource,storage::encode(&receipt)?])?;
        claim::retire_reservation(sql, stage, &r.operation)?;
    }
    Ok(send(Some(&locator), Action::ReleaseInstance { grant: grant.clone(), receipt }))
}
