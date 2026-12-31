//! Stage-local maintenance. Each call runs in the caller's transaction. The
//! ticket API is for a trusted collector, never a public RPC accepting graph ids.
use super::{Grant, MAX, Mode, storage};
use crate::sql::{Sql, SqlError, Value};
use crate::v2::objects::{
    digest,
    retention::{self, hold, release},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

type Result<T, E = SqlError> = std::result::Result<T, E>;
fn corrupt() -> SqlError {
    SqlError("invalid stage retention state".into())
}
fn mismatch() -> SqlError {
    SqlError("ack_mismatch".into())
}
fn exists(sql: &impl Sql, name: &str) -> Result<bool> {
    Ok(!sql
        .query("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1", &[Value::text(name)])?
        .is_empty())
}
fn schema(sql: &impl Sql) -> Result<()> {
    if exists(sql, "v2_retired_work")? {
        return Ok(());
    }
    retention::schema(sql)?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_dirty_holds(stage TEXT NOT NULL,pin TEXT NOT NULL,operation TEXT NOT NULL,
        generation INTEGER NOT NULL,root TEXT NOT NULL,expires INTEGER NOT NULL,PRIMARY KEY(stage,pin))",&[])?;
    sql.exec("CREATE INDEX IF NOT EXISTS v2_dirty_expiry ON v2_dirty_holds(stage,expires)", &[])?;
    sql.exec("CREATE INDEX IF NOT EXISTS v2_held_work ON v2_dirty_holds(stage,operation)", &[])?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_work_audit(operation TEXT PRIMARY KEY,audit BLOB NOT NULL)",
        &[],
    )?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_retired_work(stage TEXT NOT NULL,operation TEXT NOT NULL,task INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(stage,operation))",&[])?;
    retention::meter(sql, "v2_dirty_holds")?;
    retention::meter(sql, "v2_retired_work")
}

// Empty stages have a canonical synthetic head, not an admitted object.
fn empty(stage: &str, head: &str) -> Result<bool> {
    Ok(digest(&serde_json::to_vec(&storage::empty_head(stage)).map_err(|_| corrupt())?) == head)
}
pub(super) fn open(sql: &impl Sql, stage: &str, op: &str, head: &str) -> Result<()> {
    schema(sql)?;
    if !empty(stage, head)? {
        hold(sql, stage, "current", "", "head", head, None)?;
        hold(sql, stage, "predecessor", op, "head", head, None)?;
    }
    Ok(())
}
pub(super) fn swap(sql: &impl Sql, stage: &str, old: &str, new: &str) -> Result<()> {
    hold(sql, stage, "current", "", "head", new, None)?;
    if old != new {
        release(sql, stage, "current", "", "head", old)?;
    }
    Ok(())
}
pub(super) fn journal(sql: &impl Sql, stage: &str, op: &str, version: &str) -> Result<()> {
    hold(sql, stage, "work", op, "journal", version, None)
}
pub(super) fn retain(sql: &impl Sql, stage: &str, evidence: &str, version: &str) -> Result<()> {
    hold(sql, stage, "disposition", evidence, "evidence", version, None)
}

/// Extend the history deadline for the currently published clean head. The
/// caller has already authenticated the registry grant and routed to its stage.
pub fn retain_history(
    sql: &impl Sql,
    locator: &str,
    grant: &Grant,
    head: &str,
    until: u64,
    now: u64,
) -> Result<bool> {
    let stage = &grant.fence.stage;
    if grant.mode != Mode::Active
        || until <= now
        || until > MAX
        || !exists(sql, "v2_writer_identity")?
    {
        return Ok(false);
    }
    let key = Value::text(stage);
    if sql
        .query(
            "SELECT 1 FROM v2_writer_identity WHERE stage=?1 AND locator=?2 AND store=?3",
            &[key.clone(), Value::text(locator), Value::text(&grant.fence.store)],
        )?
        .is_empty()
    {
        return Ok(false);
    }
    let Some(lease) = storage::load(sql, stage).map_err(|_| corrupt())? else { return Ok(false) };
    if lease.check(grant, now).is_err() || empty(stage, head)? {
        return Ok(false);
    }
    let snapshot = storage::snapshot(sql, stage).map_err(|_| corrupt())?;
    if snapshot.pending.is_some() || snapshot.head != head {
        return Ok(false);
    }
    if exists(sql, "v2_dirty")?
        && !sql
            .query("SELECT 1 FROM v2_dirty WHERE stage=?1 AND root IS NOT NULL", &[key])?
            .is_empty()
    {
        return Ok(false);
    }
    schema(sql)?;
    hold(sql, stage, "current", "", "head", head, None)?;
    hold(sql, stage, "history", head, "head", head, Some(until))?;
    Ok(true)
}

pub(super) fn pin(sql: &impl Sql, stage: &str, pin: &str, head: &str, expires: u64) -> Result<()> {
    schema(sql)?;
    if !empty(stage, head)? {
        hold(sql, stage, "current", "", "head", head, None)?;
        hold(sql, stage, "reader", pin, "head", head, Some(expires))?;
    }
    // A dirty set only grows within an operation. The generation recorded on
    // each addition lets older pins keep the exact prefix, without copying it.
    sql.exec("INSERT INTO v2_dirty_holds(stage,pin,operation,generation,root,expires)
        SELECT d.stage,?2,o.operation,d.generation,d.root,?3 FROM v2_dirty d JOIN v2_operations o USING(stage)
        WHERE d.stage=?1 AND o.operation IS NOT NULL AND d.root IS NOT NULL",&[Value::text(stage),Value::text(pin),Value::int(expires)])
}

pub(super) fn unpin(sql: &impl Sql, stage: &str, pin: &str, head: &str) -> Result<()> {
    release(sql, stage, "reader", pin, "head", head)?;
    sql.exec(
        "DELETE FROM v2_dirty_holds WHERE stage=?1 AND pin=?2",
        &[Value::text(stage), Value::text(pin)],
    )
}

/// The administrative read uses the same pin lifetime as a page read.
pub fn dirty_member(
    sql: &impl Sql,
    stage: &str,
    pin: &str,
    resource: &str,
    now: u64,
) -> Result<bool> {
    if !exists(sql, "v2_dirty_holds")? || !exists(sql, "v2_dirty_members")? {
        return Ok(false);
    }
    Ok(!sql.query("SELECT 1 FROM v2_dirty_holds h JOIN v2_read_pins p ON p.stage=h.stage AND p.id=h.pin
        JOIN v2_dirty_members m ON m.operation=h.operation AND m.generation<=h.generation
        WHERE h.stage=?1 AND h.pin=?2 AND p.released=0 AND p.active=1 AND p.expires>?4 AND m.resource=?3",
        &[Value::text(stage),Value::text(pin),Value::text(resource),Value::int(now)])?.is_empty())
}

pub(super) fn audit(sql: &impl Sql, op: &str) -> Result<Option<Json>> {
    if !exists(sql, "v2_work_audit")? {
        return Ok(None);
    }
    sql.query("SELECT audit FROM v2_work_audit WHERE operation=?1", &[Value::text(op)])?
        .pop()
        .map(|row| {
            let [Value::Blob(bytes)] = row.as_slice() else { return Err(corrupt()) };
            serde_json::from_slice(bytes).map_err(|_| corrupt())
        })
        .transpose()
}

// Keep compare tokens for late RPCs and the independently readable obligations
// index. Neither one authorizes recovery of an obsolete operation's payloads.
pub(super) fn finish(sql: &impl Sql, stage: &str, op: &str) -> Result<()> {
    let key = [Value::text(stage), Value::text(op)];
    if exists(sql, "v2_checkpoints")?
        && let Some(row) = sql
            .query(
                "DELETE FROM v2_checkpoints WHERE operation=?1 RETURNING checkpoint,manifest",
                &key[1..],
            )?
            .pop()
    {
        let [Value::Blob(checkpoint), manifest] = row.as_slice() else { return Err(corrupt()) };
        let ck: Json = serde_json::from_slice(checkpoint).map_err(|_| corrupt())?;
        let same_work = |doc: &Json| {
            doc.get("stage").and_then(Json::as_str) == Some(stage)
                && doc.get("operation").and_then(Json::as_str) == Some(op)
        };
        if !same_work(&ck) {
            return Err(corrupt());
        }
        if let Value::Blob(bytes) = manifest {
            let m: Json = serde_json::from_slice(bytes).map_err(|_| corrupt())?;
            if !same_work(&m)
                || m.get("checkpoint").and_then(Json::as_str) != Some(digest(checkpoint).as_str())
            {
                return Err(corrupt());
            }
            let local_head = if m.get("delta_root").ok_or_else(corrupt)?.is_null() {
                Some(m.get("candidate_head").and_then(Json::as_str).ok_or_else(corrupt)?)
            } else {
                None
            };
            let record = json!({"stage":stage,"operation":op,"manifest":digest(bytes),
                "obligations_root":ck.get("obligations_root").ok_or_else(corrupt)?,"local_head":local_head});
            sql.exec(
                "INSERT INTO v2_work_audit(operation,audit) VALUES(?1,?2)",
                &[
                    Value::text(op),
                    Value::Blob(serde_json::to_vec(&record).map_err(|_| corrupt())?),
                ],
            )?;
        }
    }
    if let Some(row) = sql
        .query(
            "SELECT id FROM v2_roots WHERE stage=?1 AND source='predecessor' AND owner=?2",
            &key,
        )?
        .pop()
    {
        let [Value::Text(head)] = row.as_slice() else { return Err(corrupt()) };
        release(sql, stage, "predecessor", op, "head", head)?;
    }
    sql.exec("INSERT INTO v2_retired_work(stage,operation) VALUES(?1,?2)", &key)
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReleaseTicket {
    pub id: String,
    pub stage: String,
    pub parent: String,
    pub edge: String,
}
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct EdgeRelease {
    pub remaining: u64,
    pub enqueue: Option<String>,
}

fn ticket(sql: &impl Sql, stage: &str) -> Result<Option<ReleaseTicket>> {
    let Some(row) = sql
        .query(
            "SELECT ticket,parent,child FROM v2_edge_ticket WHERE stage=?1",
            &[Value::text(stage)],
        )?
        .pop()
    else {
        return Ok(None);
    };
    let [Value::Text(id), Value::Text(parent), Value::Text(edge)] =
        <[Value; 3]>::try_from(row).map_err(|_| corrupt())?
    else {
        return Err(corrupt());
    };
    Ok(Some(ReleaseTicket { id, stage: stage.to_owned(), parent, edge }))
}
fn issue(sql: &impl Sql, stage: &str) -> Result<Option<ReleaseTicket>> {
    sql.exec(
        "INSERT INTO v2_edge_ticket(stage,seq,ticket,parent,role,child)
        SELECT stage,seq,printf('%032x',seq),parent,role,child FROM v2_edges
        WHERE stage=?1 AND queued=1 ORDER BY seq LIMIT 1",
        &[Value::text(stage)],
    )?;
    ticket(sql, stage)
}

/// Commit this ticket before handing it to another transaction. A lost reply
/// (including after application) returns the same ticket until acknowledgement.
pub fn begin_reclamation(sql: &impl Sql, stage: &str, now: u64) -> Result<Option<ReleaseTicket>> {
    schema(sql)?;
    if let Some(open) = ticket(sql, stage)? {
        return Ok(Some(open));
    }
    for _ in 0..64 {
        if !expire(sql, stage, now)? {
            break;
        }
    }
    issue(sql, stage)
}

/// Decrement exactly one edge, including when older and newer admissions of
/// the same bytes overlap. The receipt and queue change commit together.
pub fn release_edge(sql: &impl Sql, t: &ReleaseTicket) -> Result<EdgeRelease> {
    let key =
        [Value::text(&t.stage), Value::text(&t.id), Value::text(&t.parent), Value::text(&t.edge)];
    let row=sql.query("SELECT seq,role,remaining FROM v2_edge_ticket WHERE stage=?1 AND ticket=?2 AND parent=?3 AND child=?4",&key)?.pop().ok_or_else(mismatch)?;
    let [seq, Value::Text(role), remaining] = row.as_slice() else { return Err(corrupt()) };
    let remaining = if *remaining == Value::Null {
        let args = [key[0].clone(), Value::text(role), key[3].clone()];
        let remaining = retention::decrement(sql, &args)?;
        if sql
            .query(
                "DELETE FROM v2_edges WHERE stage=?1 AND seq=?2 AND queued=1 RETURNING 1",
                &[key[0].clone(), seq.clone()],
            )?
            .is_empty()
        {
            return Err(corrupt());
        }
        sql.exec(
            "UPDATE v2_edge_ticket SET remaining=?2 WHERE stage=?1",
            &[key[0].clone(), Value::int(remaining)],
        )?;
        remaining
    } else {
        remaining.as_u64().ok_or_else(corrupt)?
    };
    Ok(EdgeRelease { remaining, enqueue: (remaining == 0).then(|| t.edge.clone()) })
}

pub fn acknowledge_reclamation(sql: &impl Sql, t: &ReleaseTicket) -> Result<()> {
    let args =
        [Value::text(&t.stage), Value::text(&t.id), Value::text(&t.parent), Value::text(&t.edge)];
    if sql.query("DELETE FROM v2_edge_ticket WHERE stage=?1 AND ticket=?2 AND parent=?3 AND child=?4 AND remaining IS NOT NULL RETURNING 1",&args)?.is_empty() && ticket(sql,&t.stage)?.is_some(){return Err(mismatch());}
    Ok(())
}

fn expire(sql: &impl Sql, stage: &str, now: u64) -> Result<bool> {
    let key = [Value::text(stage), Value::int(now)];
    let Some(row)=sql.query("SELECT source,owner,id FROM v2_roots WHERE stage=?1 AND expires<=?2 ORDER BY expires LIMIT 1",&key)?.pop() else{
        // A pin on the synthetic empty head can still hold a dirty generation.
        return Ok(!sql.query("DELETE FROM v2_dirty_holds WHERE stage=?1 AND pin=(
            SELECT pin FROM v2_dirty_holds WHERE stage=?1 AND expires<=?2 LIMIT 1) RETURNING 1",&key)?.is_empty());
    };
    let [Value::Text(source), Value::Text(owner), Value::Text(id)] = row.as_slice() else {
        return Err(corrupt());
    };
    if source == "reader" {
        unpin(sql, stage, owner, id)?;
    } else {
        release(sql, stage, source, owner, "head", id)?;
    }
    Ok(true)
}

// Only derived indexes and operation-local metadata. Public journal receipts,
// published declarations, outstanding obligations and tombstones outlive work.
const TABLES: &[&str] = &[
    "v2_uploads",
    "v2_journal_versions",
    "v2_journal_resources",
    "v2_resolutions",
    "v2_dispatches",
    "v2_verify_queue",
    "v2_verify_versions",
    "v2_verify_pages",
    "v2_verify_index",
    "v2_verification",
    "v2_dirty_members",
];
fn cleanup(sql: &impl Sql, stage: &str, budget: usize) -> Result<usize> {
    let Some(row)=sql.query("SELECT operation,task FROM v2_retired_work w WHERE stage=?1
        AND (task<>?2 OR NOT EXISTS(SELECT 1 FROM v2_dirty_holds h WHERE h.stage=w.stage AND h.operation=w.operation))
        ORDER BY operation LIMIT 1",&[Value::text(stage),Value::int(TABLES.len() as u64)])?.pop() else{return Ok(0)};
    let [Value::Text(op), task] = row.as_slice() else { return Err(corrupt()) };
    let task = task.as_u64().ok_or_else(corrupt)? as usize;
    let key = [Value::text(stage), Value::text(op), Value::int(budget as u64)];
    let count = if task == 0 {
        let rows = sql.query(
            "SELECT kind,id FROM v2_roots WHERE stage=?1 AND source='work' AND owner=?2 LIMIT ?3",
            &key,
        )?;
        for row in &rows {
            let [Value::Text(kind), Value::Text(id)] = row.as_slice() else {
                return Err(corrupt());
            };
            release(sql, stage, "work", op, kind, id)?;
        }
        rows.len()
    } else {
        let table = TABLES.get(task - 1).ok_or_else(corrupt)?;
        if !exists(sql, table)? {
            0
        } else {
            let qualifier = if *table == "v2_uploads" { "stage=?1 AND " } else { "" };
            let query = format!(
                "DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} WHERE {qualifier}operation=?2 LIMIT ?3) RETURNING 1"
            );
            sql.query(&query, &key)?.len()
        }
    };
    if count < budget {
        if task == TABLES.len() {
            sql.exec("DELETE FROM v2_retired_work WHERE stage=?1 AND operation=?2", &key[..2])?;
        } else {
            sql.exec(
                "UPDATE v2_retired_work SET task=task+1 WHERE stage=?1 AND operation=?2",
                &key[..2],
            )?;
        }
    }
    Ok(count.max(1))
}

/// Run at most 64 queue steps. Never steal a ticket already issued to a
/// separate collector. Locally issued tickets are applied and acknowledged in
/// this transaction, so a rollback leaves the previous queue intact.
pub fn maintain(sql: &impl Sql, stage: &str, now: u64, limit: usize) -> Result<usize> {
    if !exists(sql, "v2_retired_work")? {
        return Ok(0);
    }
    let limit = limit.min(64);
    let mut used = 0;
    let busy = ticket(sql, stage)?.is_some();
    while used < limit {
        if expire(sql, stage, now)? {
            used += 1;
            continue;
        }
        if !busy && let Some(t) = issue(sql, stage)? {
            release_edge(sql, &t)?;
            acknowledge_reclamation(sql, &t)?;
            used += 1;
            continue;
        }
        let n = cleanup(sql, stage, limit - used)?;
        if n == 0 {
            break;
        }
        used += n;
    }
    Ok(used)
}
