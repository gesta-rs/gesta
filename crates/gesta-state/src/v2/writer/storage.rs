use super::{Failure, Grant, Lease, Phase, Receipt, Result, Snapshot, conflict};
use crate::sql::{Sql, SqlError, Value};
use crate::v2::objects::digest;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;

fn corrupt() -> SqlError {
    SqlError("invalid writer record".into())
}

pub(super) fn encode(data: &impl Serialize) -> Result<Value> {
    Ok(Value::Blob(serde_json::to_vec(data).map_err(|_| corrupt())?))
}

pub(super) fn decode<T: DeserializeOwned>(value: &Value) -> Result<T> {
    let Value::Blob(bytes) = value else { return Err(corrupt().into()) };
    serde_json::from_slice(bytes).map_err(|_| Failure::Sql(corrupt()))
}

fn schema(sql: &impl Sql) -> Result<()> {
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_writers (
            stage TEXT PRIMARY KEY NOT NULL, lease BLOB NOT NULL, deadline INTEGER NOT NULL
        )",
        &[],
    )?;
    // Publication writes this fence projection in the same local transaction as its
    // head or decision. Replacing a writer must never replace an outstanding intent.
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_writer_work (
            stage TEXT PRIMARY KEY NOT NULL, head TEXT NOT NULL,
            ownership_epoch INTEGER NOT NULL DEFAULT 0, pending TEXT,
            decision_head TEXT, receipt BLOB, reservations INTEGER NOT NULL DEFAULT 0
        )",
        &[],
    )?;
    Ok(())
}

pub(super) fn registry(sql: &impl Sql) -> Result<()> {
    schema(sql)?;
    sql.exec("CREATE INDEX IF NOT EXISTS v2_deadlines ON v2_writers(deadline)", &[])?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_graph_permit (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), generation INTEGER NOT NULL
        )",
        &[],
    )?;
    sql.exec("INSERT OR IGNORE INTO v2_graph_permit VALUES (1, 1)", &[])?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_writer_requests (
            stage TEXT NOT NULL, request TEXT NOT NULL, command BLOB NOT NULL,
            nonce TEXT, generation INTEGER NOT NULL, response BLOB,
            PRIMARY KEY(stage, request)
        )",
        &[],
    )?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_writer_nonce ON v2_writer_requests(stage, nonce)
         WHERE nonce IS NOT NULL",
        &[],
    )?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_writer_pending ON v2_writer_requests(stage, generation)
         WHERE response IS NULL",
        &[],
    )?;
    Ok(())
}

pub(super) fn stage(sql: &impl Sql, locator: &str, stage: &str, store: &str) -> Result<()> {
    schema(sql)?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_writer_identity (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), locator TEXT NOT NULL,
            stage TEXT NOT NULL, store TEXT NOT NULL, bound BLOB
        )",
        &[],
    )?;
    let args = [Value::text(locator), Value::text(stage), Value::text(store)];
    sql.exec("INSERT OR IGNORE INTO v2_writer_identity VALUES (1, ?1, ?2, ?3, NULL)", &args)?;
    if sql
        .query(
            "SELECT 1 FROM v2_writer_identity WHERE locator=?1 AND stage=?2 AND store=?3",
            &args,
        )?
        .is_empty()
    {
        return Err(conflict("stale_binding"));
    }
    Ok(())
}

pub(super) fn save_binding(sql: &impl Sql, snapshot: &Snapshot) -> Result<()> {
    sql.exec("UPDATE v2_writer_identity SET bound=?1 WHERE singleton=1", &[encode(snapshot)?])?;
    Ok(())
}

pub(super) fn binding(sql: &impl Sql) -> Result<Snapshot> {
    let rows = sql.query("SELECT bound FROM v2_writer_identity WHERE singleton=1", &[])?;
    decode(rows.first().and_then(|r| r.first()).ok_or_else(corrupt)?)
}

/// Shared membership permits include incomplete acquisitions and extended eligibility.
/// Inventory can run before the first writer has created its tables.
pub fn membership_available(sql: &impl Sql, now_ms: u64) -> Result<bool, SqlError> {
    if sql
        .query("SELECT 1 FROM sqlite_master WHERE type='table' AND name='v2_writers'", &[])?
        .is_empty()
    {
        return Ok(true);
    }
    Ok(sql
        .query("SELECT 1 FROM v2_writers WHERE deadline>?1 LIMIT 1", &[Value::int(now_ms)])?
        .is_empty())
}

pub(super) fn graph(sql: &impl Sql) -> Result<u64> {
    sql.query("SELECT generation FROM v2_graph_permit WHERE singleton=1", &[])?
        .first()
        .and_then(|r| r.first())
        .and_then(Value::as_u64)
        .ok_or_else(|| corrupt().into())
}

pub(super) fn load(sql: &impl Sql, stage: &str) -> Result<Option<Lease>> {
    sql.query("SELECT lease FROM v2_writers WHERE stage=?1", &[Value::text(stage)])?
        .first()
        .map(|row| decode(row.first().ok_or_else(corrupt)?))
        .transpose()
}

pub(super) fn required(sql: &impl Sql, stage: &str) -> Result<Lease> {
    load(sql, stage)?.ok_or_else(|| conflict("stale_writer"))
}

pub(super) fn save(sql: &impl Sql, lease: &Lease) -> Result<()> {
    let deadline = if lease.phase == Phase::Closed { 0 } else { lease.fence.expires_ms };
    sql.exec(
        "INSERT INTO v2_writers(stage, lease, deadline) VALUES (?1, ?2, ?3)
         ON CONFLICT(stage) DO UPDATE SET lease=excluded.lease, deadline=excluded.deadline",
        &[Value::text(&lease.fence.stage), encode(lease)?, Value::int(deadline)],
    )?;
    Ok(())
}

pub(super) fn empty_head(stage: &str) -> serde_json::Value {
    json!({
        "deployment":0, "ownership_epoch":0, "revision":0,
        "roots":{"availability":null,"evidence":null,"ownership":null,"resources":null},
        "stage":stage
    })
}

pub(super) fn initialize_work(sql: &impl Sql, stage: &str) -> Result<()> {
    let head = empty_head(stage);
    let id = digest(&serde_json::to_vec(&head).map_err(|_| corrupt())?);
    sql.exec(
        "INSERT INTO v2_writer_work(stage, head) VALUES (?1, ?2)",
        &[Value::text(stage), Value::Text(id)],
    )?;
    Ok(())
}

pub(super) fn snapshot(sql: &impl Sql, stage: &str) -> Result<Snapshot> {
    let row = sql
        .query(
            "SELECT head, ownership_epoch, pending, receipt FROM v2_writer_work WHERE stage=?1",
            &[Value::text(stage)],
        )?
        .pop()
        .ok_or_else(corrupt)?;
    let [Value::Text(head), epoch, pending, receipt] =
        <[Value; 4]>::try_from(row).map_err(|_| corrupt())?
    else {
        return Err(corrupt().into());
    };
    Ok(Snapshot {
        head,
        ownership_epoch: epoch.as_u64().ok_or_else(corrupt)?,
        pending: match pending {
            Value::Null => None,
            Value::Text(operation) => Some(operation),
            _ => return Err(corrupt().into()),
        },
        receipt: if receipt == Value::Null { None } else { Some(decode(&receipt)?) },
    })
}

pub(super) fn reconcile(sql: &impl Sql, stage: &str, report: &Snapshot) -> Result<()> {
    let local = snapshot(sql, stage)?;
    if let Some(operation) = &local.pending
        && local.pending != report.pending
    {
        // A promoted stage may have committed just before its confirmation was lost.
        let terminal = match &local.receipt {
            Some(Receipt::Publication { operation: id, stage: owner, .. })
            | Some(Receipt::Abort { operation: id, stage: owner, .. }) => {
                id == operation && owner == stage
            }
            None => false,
        };
        if report.pending.is_some() || !terminal || local.receipt != report.receipt {
            return Err(conflict("ack_mismatch"));
        }
    }
    if !sql
        .query(
            "SELECT 1 FROM v2_writer_work WHERE stage=?1 AND decision_head IS NOT NULL
         AND head<>?2 AND decision_head<>?2",
            &[Value::text(stage), Value::text(&report.head)],
        )?
        .is_empty()
    {
        return Err(conflict("ack_mismatch"));
    }
    if local.pending.is_some() && report.pending.is_none() {
        settle(sql, stage)?;
    }
    // A local head swap that serialized before bind is authoritative while no
    // registry decision is outstanding. Preserve the predecessor otherwise.
    sql.exec(
        "UPDATE v2_writer_work SET head=?2, ownership_epoch=?3
         WHERE stage=?1 AND decision_head IS NULL",
        &[Value::text(stage), Value::text(&report.head), Value::int(report.ownership_epoch)],
    )?;
    Ok(())
}

pub(super) fn terminal(sql: &impl Sql, grant: &Grant, receipt: &Receipt) -> Result<()> {
    let stage = &grant.fence.stage;
    let work = snapshot(sql, stage)?;
    // If the registry credited its pool just before a lost release reply,
    // only the stage still has a pending slot. Both retain the exact receipt.
    let publication = matches!(receipt, Receipt::Publication { .. });
    if !receipt.matches(grant)
        || (work.pending != grant.operation && !(publication && work.pending.is_none()))
        || work.receipt.as_ref() != Some(receipt)
    {
        return Err(conflict("incomplete"));
    }
    if matches!(receipt, Receipt::Abort { head, .. } if *head != work.head)
        || sql
            .query(
                "SELECT 1 FROM v2_writer_work WHERE stage=?1 AND decision_head IS NULL
                 AND ((?2 AND pending IS NOT NULL) OR reservations=0)",
                &[Value::text(stage), Value::int(u64::from(publication))],
            )?
            .is_empty()
    {
        return Err(conflict("incomplete"));
    }
    Ok(())
}

pub(super) fn activate(sql: &impl Sql, lease: &mut Lease, receipt: &Receipt) -> Result<()> {
    terminal(sql, &lease.grant(), receipt)?;
    // Publication still owns the opening slot until capacity release. Abort
    // instead requires the release to have finished before promotion.
    if matches!(receipt, Receipt::Abort { .. }) {
        settle(sql, &lease.fence.stage)?;
    }
    lease.operation = None;
    lease.promoted = Some(receipt.clone());
    Ok(())
}

pub(super) fn settle(sql: &impl Sql, stage: &str) -> Result<()> {
    sql.exec(
        "UPDATE v2_writer_work SET pending=NULL, decision_head=NULL WHERE stage=?1",
        &[Value::text(stage)],
    )?;
    Ok(())
}
