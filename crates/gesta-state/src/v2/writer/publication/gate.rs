//! Only the registry chooses a decision. Its sequence fences readers from that
//! transaction until the stage confirms both the flip and the published head.
use super::*;

fn schema(sql: &impl Sql) -> Result<()> {
    sql.exec("CREATE TABLE IF NOT EXISTS v2_gates(stage TEXT PRIMARY KEY NOT NULL,sequence INTEGER NOT NULL,closed_by TEXT)",&[])?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_abort_choices(stage TEXT NOT NULL,operation TEXT NOT NULL,proof BLOB NOT NULL,PRIMARY KEY(stage,operation))",&[])?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_decisions(stage TEXT NOT NULL, operation TEXT NOT NULL, manifest BLOB NOT NULL,sequence INTEGER NOT NULL,opened BLOB, PRIMARY KEY(stage,operation))",&[])?;
    Ok(())
}

fn closed(sql: &impl Sql, stage: &str) -> Result<bool> {
    schema(sql)?;
    Ok(!sql
        .query(
            "SELECT 1 FROM v2_gates WHERE stage=?1 AND closed_by IS NOT NULL",
            &[Value::text(stage)],
        )?
        .is_empty())
}

pub(in super::super) fn open_gate(sql: &impl Sql, stage: &str) -> Result<()> {
    if closed(sql, stage)? {
        return Err(conflict("fenced"));
    }
    Ok(())
}

pub(in super::super) fn open_epoch(sql: &impl Sql, stage: &str) -> Result<Option<u64>> {
    if closed(sql, stage)? {
        return Ok(None);
    }
    Ok(Some(storage::snapshot(sql, stage)?.ownership_epoch))
}

fn decision(manifest: &Json, sequence: u64) -> Result<Json> {
    Ok(
        json!({"operation":manifest["operation"],"stage":manifest["stage"],"manifest":checkpoint::id(manifest)?,"revision":manifest["revision"],"gate_sequence":sequence,"phase":"decided"}),
    )
}

pub(super) struct Decided {
    pub manifest: Json,
    pub sequence: u64,
    pub opened: Option<Json>,
}

fn read(sql: &impl Sql, stage: &str, op: &str) -> Result<Option<Decided>> {
    schema(sql)?;
    let rows = sql.query(
        "SELECT manifest,sequence,opened FROM v2_decisions WHERE stage=?1 AND operation=?2",
        &[Value::text(stage), Value::text(op)],
    )?;
    let Some(row) = rows.first() else { return Ok(None) };
    let [manifest, sequence, opened] = row.as_slice() else { return Err(corrupt().into()) };
    Ok(Some(Decided {
        manifest: storage::decode(manifest)?,
        sequence: sequence.as_u64().ok_or_else(corrupt)?,
        opened: if *opened == Value::Null { None } else { Some(storage::decode(opened)?) },
    }))
}

pub(in super::super) fn decided(sql: &impl Sql, stage: &str, op: &str) -> Result<bool> {
    Ok(read(sql, stage, op)?.is_some())
}

// Both choices inspect the other's durable receipt in the same registry
// transaction. Only a decision advances the gate sequence.
pub(in super::super) fn choose_abort(
    sql: &impl Sql,
    stage: &str,
    op: &str,
    proof: &abort::Proof,
) -> Result<()> {
    open_gate(sql, stage)?;
    if sql.query("INSERT INTO v2_abort_choices(stage,operation,proof) VALUES(?1,?2,?3)
        ON CONFLICT(stage,operation) DO UPDATE SET proof=excluded.proof WHERE proof=excluded.proof RETURNING 1",
        &[Value::text(stage),Value::text(op),storage::encode(proof)?])?.is_empty() {
        return Err(conflict("ack_mismatch"));
    }
    Ok(())
}

pub(super) fn choose(
    sql: &impl Sql,
    grant: &Grant,
    op: &str,
    m: &Json,
    resume: bool,
) -> Result<Response> {
    let stage = &grant.fence.stage;
    let locator = current(sql, &grant.fence)?.binding.locator;
    let sequence = if let Some(record) = read(sql, stage, op)? {
        if record.manifest != *m {
            return Err(conflict("manifest_mismatch"));
        }
        if resume && let Some(gate) = record.opened {
            return Ok(forward(grant, op, Some(&locator), Step::Finish(gate)));
        }
        record.sequence
    } else {
        if !sql
            .query(
                "SELECT 1 FROM v2_abort_choices WHERE stage=?1 AND operation=?2",
                &[Value::text(stage), Value::text(op)],
            )?
            .is_empty()
        {
            return Err(conflict("aborting"));
        }
        capacity::require_admitted(sql, grant, op)?;
        let snapshot = storage::snapshot(sql, stage)?;
        if m["stage"] != *stage
            || m["operation"] != op
            || m["membership_generation"] != grant.fence.membership_generation
            || m["ownership_epoch"] != snapshot.ownership_epoch
            || snapshot.pending.as_deref().is_some_and(|pending| pending != op)
            || m["delta_root"].is_null()
        {
            return Err(conflict("stale_owner"));
        }
        let key = Value::text(stage);
        let rows = sql.query(
            "SELECT sequence,closed_by FROM v2_gates WHERE stage=?1",
            std::slice::from_ref(&key),
        )?;
        let seq = match rows.first().map(Vec::as_slice) {
            None => 1,
            Some([prior, Value::Null]) => next(prior.as_u64().ok_or_else(corrupt)?)?,
            _ => return Err(conflict("fenced")),
        };
        next(seq)?;
        let prior = m["predecessor_head"].as_str().ok_or_else(corrupt)?;
        let target = m["candidate_head"].as_str().ok_or_else(corrupt)?;
        sql.exec(
            "INSERT INTO v2_decisions(stage,operation,sequence,manifest) VALUES(?1,?2,?3,?4)",
            &[Value::text(stage), Value::text(op), Value::int(seq), storage::encode(m)?],
        )?;
        sql.exec("INSERT INTO v2_gates(stage,sequence,closed_by) VALUES(?1,?2,?3) ON CONFLICT(stage) DO UPDATE SET sequence=excluded.sequence,closed_by=excluded.closed_by",&[key,Value::int(seq),Value::text(op)])?;
        sql.exec("UPDATE v2_writer_work SET pending=?2,head=?3,decision_head=?4,receipt=NULL WHERE stage=?1",&[Value::text(stage),Value::text(op),Value::text(prior),Value::text(target)])?;
        seq
    };
    let result = decision(m, sequence)?;
    Ok(if resume {
        forward(grant, op, Some(&locator), Step::Install(result))
    } else {
        Response::json(200, &result)
    })
}

pub(super) fn pending(sql: &impl Sql, stage: &str, op: &str) -> Result<Decided> {
    let record = read(sql, stage, op)?.ok_or_else(|| conflict("not_decided"))?;
    if record.opened.is_some()
        && !sql
            .query(
                "SELECT 1 FROM v2_gates WHERE stage=?1 AND sequence>?2",
                &[Value::text(stage), Value::int(next(record.sequence)?)],
            )?
            .is_empty()
    {
        return Err(conflict("superseded_operation"));
    }
    if record.opened.is_some()
        || sql
            .query(
                "SELECT 1 FROM v2_gates WHERE stage=?1 AND closed_by=?2 AND sequence=?3",
                &[Value::text(stage), Value::text(op), Value::int(record.sequence)],
            )?
            .is_empty()
    {
        return Err(conflict("stale_decision"));
    }
    Ok(record)
}

pub(super) fn open(sql: &impl Sql, grant: &Grant, op: &str, ack: &Json) -> Result<Response> {
    let stage = &grant.fence.stage;
    let locator = current(sql, &grant.fence)?.binding.locator;
    let record = read(sql, stage, op)?.ok_or_else(|| conflict("not_decided"))?;
    if let Some(gate) = record.opened {
        if *ack != stage_ack(&record.manifest, record.sequence, epoch(&gate)?, false)? {
            return Err(conflict("ack_mismatch"));
        }
        return Ok(forward(grant, op, Some(&locator), Step::Finish(gate)));
    }
    let cursor = shadow::cursor(sql, stage, op)?.ok_or_else(|| conflict("incomplete"))?;
    let expected = stage_ack(&record.manifest, record.sequence, epoch(&cursor)?, false)?;
    if *ack != expected || cursor.get("receipt") != Some(&owner_ack(&record.manifest)?) {
        return Err(conflict("ack_mismatch"));
    }
    let seq = next(record.sequence)?;
    let mut gate = expected;
    let fields = gate.as_object_mut().ok_or_else(corrupt)?;
    fields.insert("gate".into(), json!("open"));
    fields.insert("gate_sequence".into(), json!(seq));
    if sql.query("UPDATE v2_gates SET sequence=?4,closed_by=NULL WHERE stage=?1 AND closed_by=?2 AND sequence=?3 RETURNING 1",&[Value::text(stage),Value::text(op),Value::int(record.sequence),Value::int(seq)])?.is_empty(){return Err(conflict("stale_decision"))}
    claim::retire_installed(sql, stage, op)?;
    sql.exec(
        "UPDATE v2_decisions SET opened=?3 WHERE stage=?1 AND operation=?2",
        &[Value::text(stage), Value::text(op), storage::encode(&gate)?],
    )?;
    sql.exec("UPDATE v2_writer_work SET head=decision_head,decision_head=NULL,ownership_epoch=?2,receipt=?3 WHERE stage=?1",&[Value::text(stage),Value::int(ack["ownership_epoch"].as_u64().ok_or_else(corrupt)?),storage::encode(&receipt(&record.manifest)?)?])?;
    Ok(forward(grant, op, Some(&locator), Step::Finish(gate)))
}
