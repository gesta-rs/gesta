//! The opening receipt is immutable. Capacity and journal transitions update only the
//! current header, inside the same stage transaction that checked the writer.

use super::{
    Failure, Grant, Mode, Response, Result, Sql, SqlError, bad_request, capacity, conflict, refuse,
    storage,
};
use crate::sql::Value;
use crate::v2::objects::{Error as ObjectError, Objects};
use serde_json::{Value as Json, json};

const OPENING_BYTES: u64 = 4096;

impl From<ObjectError> for Failure {
    fn from(error: ObjectError) -> Self {
        match error {
            ObjectError::Sql(error) => error.into(),
            ObjectError::Invalid => refuse(400, "invalid_object"),
            ObjectError::TooLarge => refuse(413, "object_too_large"),
            ObjectError::Conflict => conflict("immutable_conflict"),
            ObjectError::Missing => conflict("missing_object"),
        }
    }
}

fn corrupt() -> SqlError {
    SqlError("invalid stage operation record".into())
}

pub(super) fn schema(sql: &impl Sql) -> Result<()> {
    // One preallocated opening slot per stage. Occupying the slot debits the whole
    // allowance until terminal cleanup, independently of the work reservation.
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_operations (
            stage TEXT PRIMARY KEY NOT NULL, free INTEGER NOT NULL,
            operation TEXT, opening BLOB, header BLOB
        )",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_dirty (
            stage TEXT PRIMARY KEY NOT NULL, generation INTEGER NOT NULL, root TEXT
        )",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_uploads (
            stage TEXT NOT NULL, operation TEXT NOT NULL, kind TEXT NOT NULL, id TEXT NOT NULL,
            PRIMARY KEY(stage, operation, kind, id)
        )",
        &[],
    )?;
    Ok(())
}

fn check_features(body: &Json) -> Result<()> {
    let required = body["required"].as_array().ok_or_else(bad_request)?;
    if required.len() > 16
        || required.iter().any(|name| !name.as_str().is_some_and(|s| (1..=64).contains(&s.len())))
        || !required.is_sorted_by(|a, b| a.as_str() < b.as_str())
    {
        return Err(bad_request());
    }
    if !matches!(required.as_slice(),[core,operation] if core=="core.3" && operation=="operation.1")
    {
        return Err(refuse(426, "unsupported_feature"));
    }
    Ok(())
}

fn hex(value: &Json, length: usize) -> Result<&str> {
    value
        .as_str()
        .filter(|s| s.len() == length && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .ok_or_else(bad_request)
}

fn dirty(sql: &impl Sql, stage: &str) -> Result<u64> {
    let rows =
        sql.query("SELECT generation, root FROM v2_dirty WHERE stage=?1", &[Value::text(stage)])?;
    match rows.first().map(Vec::as_slice) {
        None => Ok(0),
        Some([generation, Value::Null]) => {
            generation.as_u64().filter(|&n| n <= super::MAX).ok_or_else(|| corrupt().into())
        }
        Some([_, Value::Text(_)]) => Err(conflict("recovery_required")),
        _ => Err(corrupt().into()),
    }
}

fn encoded(header: &Json) -> Result<Value> {
    let value = storage::encode(header)?;
    if !matches!(&value, Value::Blob(bytes) if bytes.len() <= OPENING_BYTES as usize) {
        return Err(corrupt().into());
    }
    Ok(value)
}

pub(super) fn open(sql: &impl Sql, grant: &Grant, body: &Json) -> Result<Response> {
    check_features(body)?;
    let fields = body.as_object().ok_or_else(bad_request)?;
    if fields.keys().any(|key| {
        !matches!(
            key.as_str(),
            "operation"
                | "grant"
                | "required"
                | "predecessor"
                | "requested_capacity"
                | "opening_bytes"
        )
    }) {
        return Err(refuse(400, "unknown_field"));
    }
    let operation = body["operation"].as_str().ok_or_else(bad_request)?;
    let predecessor = hex(&body["predecessor"], 64)?;
    let requested = hex(&body["requested_capacity"], 32)?;
    if body["opening_bytes"].as_u64().ok_or_else(bad_request)? != OPENING_BYTES {
        return Err(conflict("invalid_quote"));
    }
    let fence = &grant.fence;
    let stage = &fence.stage;
    let work = storage::snapshot(sql, stage)?;
    schema(sql)?;
    if work.pending.is_some() {
        let current = read(sql, grant, operation, false)?;
        if matches!(
            current.get("phase").and_then(Json::as_str),
            Some("aborting" | "releasing" | "released")
        ) {
            return Err(conflict("aborting"));
        }
        let receipt = read(sql, grant, operation, true)?;
        if receipt.get("requested_capacity").and_then(Json::as_str) != Some(requested) {
            return Err(conflict("reservation_mismatch"));
        }
        if receipt.get("predecessor_head").and_then(Json::as_str) != Some(predecessor) {
            return Err(conflict("request_conflict"));
        }
        return Ok(Response::json(200, &receipt));
    }
    if grant.mode != Mode::Active {
        return Err(conflict("recovery_only"));
    }
    if super::publication::result(sql, operation)?.is_some() {
        return Err(conflict("id_collision"));
    }
    if work.head != predecessor {
        return Err(conflict("stale_plan"));
    }
    let generation = dirty(sql, stage)?;
    let header = json!({
        "store":fence.store, "stage":stage, "operation":operation,
        "binding_generation":fence.binding_generation, "graph_generation":fence.graph_generation,
        "membership_generation":fence.membership_generation, "ownership_epoch":work.ownership_epoch,
        "predecessor_head":predecessor, "dirty":{"generation":generation,"root":null},
        "phase":"opening", "opening_bytes":OPENING_BYTES, "requested_capacity":requested,
        "capacity":null, "checkpoint":null, "plan_root":null, "journal_root":null,
        "obligations_root":null, "resolution_root":null
    });
    let slot =
        [Value::text(stage), Value::int(OPENING_BYTES), Value::text(operation), encoded(&header)?];
    sql.exec("INSERT OR IGNORE INTO v2_operations(stage, free) VALUES (?1, ?2)", &slot[..2])?;
    if sql
        .query(
            "UPDATE v2_operations SET free=free-?2, operation=?3, opening=?4, header=NULL
         WHERE stage=?1 AND free>=?2 AND operation IS NULL RETURNING 1",
            &slot,
        )?
        .is_empty()
    {
        return Err(refuse(507, "capacity"));
    }
    sql.exec("INSERT OR IGNORE INTO v2_dirty(stage, generation) VALUES (?1, 0)", &slot[..1])?;
    let [stage_id, _, operation_id, _] = slot;
    if sql
        .query(
            "UPDATE v2_writer_work SET pending=?2, receipt=NULL
         WHERE stage=?1 AND pending IS NULL AND head=?3 AND ownership_epoch=?4 RETURNING 1",
            &[stage_id, operation_id, Value::Text(work.head), Value::int(work.ownership_epoch)],
        )?
        .is_empty()
    {
        return Err(corrupt().into());
    }
    super::reclaim::open(sql, stage, operation, predecessor)?;
    Ok(Response::json(200, &header))
}

fn read(sql: &impl Sql, grant: &Grant, operation: &str, opening: bool) -> Result<Json> {
    if grant.operation.as_deref().is_some_and(|id| id != operation) {
        return Err(conflict("wrong_operation"));
    }
    let fence = &grant.fence;
    let rows = sql.query(
        "SELECT CASE WHEN ?3 THEN opening ELSE COALESCE(header, opening) END
         FROM v2_operations AS o JOIN v2_writer_work AS w ON o.stage=w.stage AND o.operation=w.pending
         WHERE o.stage=?1 AND o.operation=?2",
        &[Value::text(&fence.stage), Value::text(operation), Value::int(u64::from(opening))],
    )?;
    let record =
        rows.first().and_then(|row| row.first()).ok_or_else(|| conflict("wrong_operation"))?;
    let header: Json = storage::decode(record)?;
    let text = |name: &str| header.get(name).and_then(Json::as_str);
    let number = |name: &str| header.get(name).and_then(Json::as_u64);
    if text("operation") != Some(operation)
        || text("stage") != Some(fence.stage.as_str())
        || text("store") != Some(fence.store.as_str())
    {
        return Err(corrupt().into());
    }
    if number("binding_generation") != Some(fence.binding_generation) {
        return Err(conflict("stale_binding"));
    }
    // New projects and stages can advance membership after expiry. Keep the
    // opening generation in the header and any immutable checkpoint. Only the
    // successor bound to this slot may inherit it, including the final capacity
    // release after publication has promoted that successor.
    let membership = number("membership_generation").ok_or_else(corrupt)?;
    if membership != fence.membership_generation {
        if membership == 0 || membership > fence.membership_generation {
            return Err(conflict("stale_membership"));
        }
        let inherited = match grant.mode {
            Mode::RecoveryOnly => grant.operation.as_deref() == Some(operation),
            Mode::Active => matches!(
                storage::required(sql, &fence.stage)?.promoted,
                Some(super::Receipt::Publication { operation: id, .. }) if id == operation
            ),
        };
        if !inherited {
            return Err(conflict("stale_membership"));
        }
    }
    if number("graph_generation") != Some(fence.graph_generation) {
        return Err(conflict("stale_permit"));
    }
    Ok(header)
}

/// Activation and transfer of a running dispatch share a stage transaction.
/// Earlier capacity steps and frozen publication cursors resume where they stopped.
pub(super) fn takeover(sql: &impl Sql, stage: &str, operation: &str) -> Result<()> {
    schema(sql)?;
    let rows = sql.query(
        "SELECT header FROM v2_operations WHERE stage=?1 AND operation=?2 AND header IS NOT NULL",
        &[Value::text(stage), Value::text(operation)],
    )?;
    if let Some(record) = rows.first().and_then(|row| row.first()) {
        let mut header: Json = storage::decode(record)?;
        if header.get("phase").and_then(Json::as_str) == Some("applying") {
            *header.get_mut("phase").ok_or_else(corrupt)? = json!("recovering");
            save(sql, &header)?;
        }
    }
    Ok(())
}

pub(super) fn load(sql: &impl Sql, grant: &Grant, operation: &str) -> Result<Json> {
    schema(sql)?;
    read(sql, grant, operation, false)
}

/// The caller checks the expected phase on `load` in this transaction. A missing
/// pending slot here is an invariant violation: roll back any associated debits.
pub(super) fn save(sql: &impl Sql, header: &Json) -> Result<()> {
    let stage = header["stage"].as_str().ok_or_else(corrupt)?;
    let operation = header["operation"].as_str().ok_or_else(corrupt)?;
    if sql
        .query(
            "UPDATE v2_operations SET header=?3 WHERE stage=?1 AND operation=?2
         AND EXISTS (SELECT 1 FROM v2_writer_work WHERE stage=?1 AND pending=?2) RETURNING 1",
            &[Value::text(stage), Value::text(operation), encoded(header)?],
        )?
        .is_empty()
    {
        return Err(corrupt().into());
    }
    Ok(())
}

pub(super) fn free(sql: &impl Sql, stage: &str, op: &str) -> Result<()> {
    super::reclaim::finish(sql, stage, op)?;
    if sql.query("UPDATE v2_operations SET operation=NULL,opening=NULL,header=NULL,free=?3 WHERE stage=?1 AND operation=?2 AND free=0 RETURNING 1",
        &[Value::text(stage),Value::text(op),Value::int(OPENING_BYTES)])?.is_empty(){return Err(corrupt().into())}
    Ok(())
}

pub(super) fn uploaded(
    sql: &impl Sql,
    stage: &str,
    operation: &str,
    kind: &str,
    id: &str,
) -> Result<bool> {
    Ok(!sql
        .query(
            "SELECT 1 FROM v2_uploads WHERE stage=?1 AND operation=?2 AND kind=?3 AND id=?4",
            &[Value::text(stage), Value::text(operation), Value::text(kind), Value::text(id)],
        )?
        .is_empty())
}

pub(super) fn staging(sql: &impl Sql, grant: &Grant, body: &Json) -> Result<Response> {
    let stage = &grant.fence.stage;
    let operation = body["operation"].as_str().ok_or_else(bad_request)?;
    let header = load(sql, grant, operation)?;
    match header.get("phase").and_then(Json::as_str) {
        Some("ready" | "frozen" | "reserved" | "applying" | "recovering") => (),
        Some("opening") => return Err(conflict("incomplete")),
        Some("releasing" | "released") => return Err(conflict("released")),
        _ => return Err(conflict("invalid_phase")),
    }
    let kind = body["kind"].as_str().ok_or_else(bad_request)?;
    let id = body["id"].as_str().ok_or_else(bad_request)?;
    Objects::open(sql, stage)?.stage_with(body, |bytes| -> Result<()> {
        if !uploaded(sql, stage, operation, kind, id)? {
            capacity::charge_upload(sql, grant, operation, bytes as u64)?;
            sql.exec(
                "INSERT INTO v2_uploads(stage, operation, kind, id) VALUES (?1, ?2, ?3, ?4)",
                &[Value::text(stage), Value::text(operation), Value::text(kind), Value::text(id)],
            )?;
        }
        Ok(())
    })?;
    crate::v2::objects::retention::hold(sql, stage, "work", operation, kind, id, None)?;
    Ok(Response::json(200, &json!({"id":id, "kind":kind})))
}
