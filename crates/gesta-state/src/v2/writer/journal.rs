//! The stage transaction serializes the slot CAS, immutable version, resolution
//! and both header roots. The receipt identifies bytes, never a provider permit.
mod admission;
mod index;

use super::*;
use crate::sql::Value;
use crate::v2::objects::{Objects, digest};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::Value as Json;

pub(super) use index::{obligations_root, resolutions, root};

fn corrupt() -> SqlError {
    SqlError("invalid stage journal".into())
}

pub(super) fn schema(sql: &impl Sql) -> Result<()> {
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_journal (
        operation TEXT NOT NULL, resource TEXT NOT NULL, dispatch TEXT NOT NULL,
        entry TEXT NOT NULL, unresolved_by INTEGER, started INTEGER NOT NULL, PRIMARY KEY(operation,dispatch))",
        &[],
    )?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_journal_by_resource
        ON v2_journal(operation,resource,dispatch)",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_journal_resources (
        operation TEXT NOT NULL, resource TEXT NOT NULL, entry TEXT NOT NULL,
        PRIMARY KEY(operation,resource))",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_resolutions (
        operation TEXT NOT NULL, dispatch TEXT NOT NULL, entry TEXT NOT NULL,
        PRIMARY KEY(operation,dispatch))",
        &[],
    )?;
    // A settled version must not restore an earlier compare token, even after
    // pending -> unknown. Keep old tokens for the lifetime of the operation.
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_journal_versions (
        operation TEXT NOT NULL, version TEXT NOT NULL, length INTEGER NOT NULL,
        PRIMARY KEY(operation,version))",
        &[],
    )?;
    Ok(())
}

fn slot(sql: &impl Sql, op: &str, dispatch: &str) -> Result<Option<Json>> {
    let rows = sql.query(
        "SELECT entry FROM v2_journal WHERE operation=?1 AND dispatch=?2",
        &[Value::text(op), Value::text(dispatch)],
    )?;
    match rows.first().map(Vec::as_slice) {
        None => Ok(None),
        Some([Value::Text(entry)]) => Ok(Some(serde_json::from_str(entry).map_err(|_| corrupt())?)),
        _ => Err(corrupt().into()),
    }
}

pub(super) fn load(sql: &impl Sql, op: &str, dispatch: &str) -> Result<Option<Json>> {
    schema(sql)?;
    slot(sql, op, dispatch)
}

fn validate_transition(
    current: Option<&Json>,
    expected: &Json,
    action: &str,
    outcome: &str,
) -> Result<()> {
    if expected != current.map_or(&Json::Null, |entry| &entry["version"]) {
        return Err(conflict("stale_journal"));
    }
    let valid = match current {
        None => outcome == "pending",
        Some(entry) => match entry["outcome"].as_str() {
            Some("pending" | "unknown") => match outcome {
                "unknown" => entry["outcome"] == "pending",
                "failed" => true,
                "observed" => matches!(
                    action,
                    "create" | "update" | "replace_create_first" | "create_replacement"
                ),
                "deleted" => matches!(action, "delete" | "cleanup"),
                "deleted_prior" => action == "replace_delete_first",
                _ => false,
            },
            _ => false,
        },
    };
    if !valid {
        return Err(conflict("journal_outcome"));
    }
    Ok(())
}

fn check_version(
    sql: &impl Sql,
    grant: &Grant,
    op: &str,
    version: &str,
    length: u64,
) -> Result<()> {
    let args = [Value::text(op), Value::text(version)];
    if !sql
        .query("SELECT 1 FROM v2_journal_versions WHERE operation=?1 AND version=?2", &args)?
        .is_empty()
    {
        return Err(conflict("stale_journal"));
    }
    let limit = capacity::journal_limit(sql, grant, op)?;
    let rows = sql.query(
        "SELECT COALESCE(sum(length),0) FROM v2_journal_versions WHERE operation=?1",
        &args[..1],
    )?;
    let used =
        rows.first().and_then(|row| row.first()).and_then(Value::as_u64).ok_or_else(corrupt)?;
    if length > limit.saturating_sub(used) {
        return Err(refuse(507, "capacity"));
    }
    Ok(())
}

pub(super) fn admit(
    sql: &impl Sql,
    grant: &Grant,
    body: &Json,
    owners: &claim::existing::Owners,
) -> Result<Response> {
    let fields = body.as_object().ok_or_else(bad_request)?;
    if fields.keys().any(|k| {
        !matches!(
            k.as_str(),
            "grant"
                | "operation"
                | "dispatch"
                | "resource"
                | "version"
                | "dirty_generation"
                | "resolution_root"
        )
    }) {
        return Err(refuse(400, "unknown_field"));
    }
    let text = |k: &str| body[k].as_str().ok_or_else(bad_request);
    let op = text("operation")?;
    let header = operation::load(sql, grant, op)?;
    match header.get("phase").and_then(Json::as_str) {
        Some("opening" | "ready" | "frozen") => return Err(conflict("bounds_pending")),
        Some("applying" | "recovering" | "reserved") => (),
        _ => return Err(conflict("invalid_phase")),
    }
    let dispatch = text("dispatch")?;
    let resource = text("resource")?;
    let plan = admission::plan(sql, op, dispatch, resource)?;
    if (plan.reduced || body.get("resolution_root").is_some())
        && body.get("resolution_root") != header.get("resolution_root")
    {
        return Err(conflict("resolution_conflict"));
    }
    plan.check(sql, grant, &header, body, true, owners)?;
    let entry = slot(sql, op, dispatch)?.ok_or_else(|| conflict("stale_journal"))?;
    if entry.get("stage").and_then(Json::as_str) != Some(&grant.fence.stage)
        || entry.get("operation").and_then(Json::as_str) != Some(op)
        || entry.get("dispatch").and_then(Json::as_str) != Some(dispatch)
        || entry.get("outcome").and_then(Json::as_str) != Some("pending")
        || entry.get("version").and_then(Json::as_str) != Some(text("version")?)
        || entry.get("resource").and_then(Json::as_str) != Some(resource)
    {
        return Err(conflict("stale_journal"));
    }
    if sql.query("UPDATE v2_journal SET started=1,unresolved_by=?3 WHERE operation=?1 AND dispatch=?2 AND started=0 RETURNING 1",
        &[Value::text(op),Value::text(dispatch),Value::int(grant.fence.writer_generation)])?.is_empty(){
        return Err(conflict("stale_journal"));
    }
    Ok(Response::json(200, &json!({"allowed":true})))
}

pub(super) fn record(
    sql: &impl Sql,
    grant: &Grant,
    body: &Json,
    owners: &claim::existing::Owners,
    start: bool,
) -> Result<Response> {
    let text = |key: &str| body[key].as_str().ok_or_else(bad_request);
    let op = text("operation")?;
    let mut header = operation::load(sql, grant, op)?;
    match header.get("phase").and_then(Json::as_str) {
        Some("opening" | "ready" | "frozen") => return Err(conflict("bounds_pending")),
        Some("reserved" | "applying" | "recovering") => (),
        _ => return Err(conflict("invalid_phase")),
    }
    let dispatch = text("dispatch")?;
    let resource = text("resource")?;
    let outcome = text("outcome")?;
    let expected = body.get("expected").ok_or_else(bad_request)?;
    if !expected.is_null()
        && !expected.as_str().is_some_and(|id| {
            id.len() == 64 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
    {
        return Err(bad_request());
    }
    if (outcome == "pending") != body.get("dirty_generation").is_some() {
        return Err(bad_request());
    }
    let fields = body.as_object().ok_or_else(bad_request)?;
    if fields.keys().any(|key| {
        !matches!(
            key.as_str(),
            "grant"
                | "operation"
                | "dispatch"
                | "resource"
                | "outcome"
                | "expected"
                | "record"
                | "dirty_generation"
                | "resolution_root"
        )
    }) {
        return Err(refuse(400, "unknown_field"));
    }
    if body.get("resolution_root").is_some_and(|root| Some(root) != header.get("resolution_root")) {
        return Err(conflict("resolution_conflict"));
    }
    let plan = admission::plan(sql, op, dispatch, resource)?;
    if plan.action == "noop"
        || (plan.reduced && body.get("resolution_root") != header.get("resolution_root"))
    {
        return Err(conflict("resolution_conflict"));
    }
    let current = load(sql, op, dispatch)?;
    // Only the transaction that inserts a new pending slot may authorize a
    // send. An exact replay of its receipt must go through observation instead.
    if start {
        if outcome != "pending" || !expected.is_null() {
            return Err(bad_request());
        }
        if current.is_some() {
            return Err(conflict("stale_journal"));
        }
    }
    let encoded = text("record")?;
    if encoded.len() > (crate::MAX_VALUE_BYTES * 8).div_ceil(6) {
        return Err(refuse(413, "object_too_large"));
    }
    let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| bad_request())?;
    let length = bytes.len() as u64;
    let version = digest(&bytes);
    let receipt = || Response::json(200, &json!({"version":version,"length":length}));
    if let Some(entry) = &current {
        if entry["resource"] != resource
            || entry["stage"] != grant.fence.stage
            || entry["operation"] != op
            || entry["dispatch"] != dispatch
        {
            return Err(corrupt().into());
        }
        if entry["version"] == version {
            if entry["outcome"] != outcome {
                return Err(conflict("journal_outcome"));
            }
            // Return the installed receipt without re-running dispatch admission.
            return Ok(receipt());
        }
    }
    validate_transition(current.as_ref(), expected, &plan.action, outcome)?;
    if outcome == "pending" {
        plan.check(sql, grant, &header, body, false, owners)?;
    }
    check_version(sql, grant, op, &version, length)?;
    let predecessor = match &current {
        Some(entry) => entry["predecessor"].as_u64(),
        None => recovery::predecessor(sql, &header)?.get("revision").and_then(Json::as_u64),
    }
    .ok_or_else(corrupt)?;
    let entry = json!({"stage":grant.fence.stage,"operation":op,"resource":resource,"dispatch":dispatch,
        "predecessor":predecessor,"outcome":outcome,"version":version,"length":length});
    // Only rollback errors may follow the immutable admission.
    Objects::open(sql, &grant.fence.stage)?.put("journal", &version, bytes)?;
    super::reclaim::journal(sql, &grant.fence.stage, op, &version)?;
    sql.exec(
        "INSERT INTO v2_journal_versions(operation,version,length) VALUES (?1,?2,?3)",
        &[Value::text(op), Value::text(&version), Value::int(length)],
    )?;
    // Unknown keeps the writer of the original attempt, not the observer's.
    sql.exec("INSERT INTO v2_journal(operation,resource,dispatch,entry,unresolved_by,started) VALUES (?1,?2,?3,?4,?5,?7)
              ON CONFLICT(operation,dispatch) DO UPDATE SET entry=excluded.entry,
              unresolved_by=CASE WHEN ?6 THEN unresolved_by ELSE NULL END",
             &[Value::text(op), Value::text(resource), Value::text(dispatch), Value::Text(entry.to_string()),
               Value::int(grant.fence.writer_generation), Value::int(u64::from(outcome == "unknown")),Value::int(u64::from(start))])?;
    if outcome == "failed" || (outcome == "pending" && !plan.reduced) {
        let mode = if outcome == "failed" { "refused" } else { "approved" };
        let resolution =
            json!({"mode":mode,"action":plan.action,"instance":plan.instance,"intent":plan.intent});
        sql.exec(
            "INSERT INTO v2_resolutions(operation,dispatch,entry) VALUES (?1,?2,?3)
                  ON CONFLICT(operation,dispatch) DO UPDATE SET entry=excluded.entry",
            &[Value::text(op), Value::text(dispatch), Value::Text(resolution.to_string())],
        )?;
        *header.get_mut("resolution_root").ok_or_else(corrupt)? = index::resolutions(sql, op)?;
    }
    if matches!(outcome, "unknown" | "failed") {
        *header.get_mut("phase").ok_or_else(corrupt)? = json!("recovering");
    }
    *header.get_mut("journal_root").ok_or_else(corrupt)? = index::journal(sql, op, resource)?;
    operation::save(sql, &header)?;
    Ok(receipt())
}
