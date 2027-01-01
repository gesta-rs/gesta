//! The stage proves absence of effects from durable journal slots. A verified
//! ownership change competes with decision at the registry before any retirement.
use super::*;
use crate::sql::Value;
use serde_json::Value as Json;

fn corrupt() -> SqlError {
    SqlError("invalid abort state".into())
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Proof {
    stage: String,
    membership_generation: u64,
    ownership_epoch: u64,
    predecessor_head: String,
    operation: String,
    revision: u64,
    candidate: Option<Candidate>,
    journal_root: Option<String>,
    applied: bool,
    admission: Admission,
    unresolved: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Admission {
    Open,
    Closed,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Candidate {
    manifest: String,
    checkpoint: String,
    inventory: String,
}

fn proof(sql: &impl Sql, header: &Json, manifest: Option<&Json>, applied: bool) -> Result<Proof> {
    let text = |key: &str| header[key].as_str().map(str::to_owned).ok_or_else(corrupt);
    let number = |key: &str| header[key].as_u64().ok_or_else(corrupt);
    let operation = text("operation")?;
    let (revision, candidate) = if let Some(m) = manifest {
        let hash = checkpoint::id(m)?;
        verify::proven(sql, &operation, &hash)?;
        (
            m["revision"].as_u64().ok_or_else(corrupt)?,
            Some(Candidate {
                manifest: hash,
                checkpoint: m["checkpoint"].as_str().ok_or_else(corrupt)?.into(),
                inventory: m["inventory"].as_str().ok_or_else(corrupt)?.into(),
            }),
        )
    } else {
        let prior = recovery::predecessor(sql, header)?;
        (prior.get("revision").and_then(Json::as_u64).ok_or_else(corrupt)?, None)
    };
    Ok(Proof {
        stage: text("stage")?,
        membership_generation: number("membership_generation")?,
        ownership_epoch: number("ownership_epoch")?,
        predecessor_head: text("predecessor_head")?,
        operation,
        revision,
        candidate,
        journal_root: header["journal_root"].as_str().map(str::to_owned),
        applied,
        admission: Admission::Closed,
        unresolved: 0,
    })
}

pub(super) fn waiting(sql: &impl Sql, op: &str) -> Result<Option<Proof>> {
    sql.exec("CREATE TABLE IF NOT EXISTS v2_abort_pending(operation TEXT PRIMARY KEY,proof BLOB NOT NULL)",&[])?;
    let rows =
        sql.query("SELECT proof FROM v2_abort_pending WHERE operation=?1", &[Value::text(op)])?;
    rows.first().and_then(|row| row.first()).map(storage::decode).transpose()
}

fn arbitrate(grant: &Grant, op: &str, proof: Proof) -> Response {
    send(None, Action::Abort { grant: grant.clone(), operation: op.into(), proof: Some(proof) })
}

// Every failed slot must have a matching definitive refusal resolution. An
// absent resolution or an in-flight call is not a negative observation.
fn effects(sql: &impl Sql, op: &str) -> Result<bool> {
    journal::schema(sql)?;
    let rows=sql.query("SELECT coalesce(max(CASE
        WHEN j.unresolved_by IS NOT NULL OR json_extract(j.entry,'$.outcome') IN ('pending','unknown') THEN 2
        WHEN json_extract(j.entry,'$.outcome')='failed' AND json_extract(r.entry,'$.mode')='refused' THEN 0
        ELSE 1 END),0) FROM v2_journal j LEFT JOIN v2_resolutions r USING(operation,dispatch) WHERE j.operation=?1",&[Value::text(op)])?;
    match rows.first().and_then(|r| r.first()).and_then(Value::as_u64) {
        Some(0) => Ok(false),
        Some(1) => Ok(true),
        Some(2) => Err(conflict("outcome_unknown")),
        _ => Err(corrupt().into()),
    }
}

pub(super) fn receipt(header: &Json) -> Result<Receipt> {
    let text = |key: &str| header[key].as_str().map(str::to_owned).ok_or_else(corrupt);
    Ok(Receipt::Abort {
        head: text("predecessor_head")?,
        operation: text("operation")?,
        phase: Aborted::Aborted,
        stage: text("stage")?,
    })
}

fn completed(grant: &Grant, receipt: Receipt) -> Result<Response> {
    let Receipt::Abort { head, .. } = &receipt else { return Err(conflict("decided")) };
    if grant.mode == Mode::RecoveryOnly {
        return Ok(send(
            None,
            Action::Promote { grant: grant.clone(), local_head: Some(head.clone()), receipt },
        ));
    }
    Ok(Response::json(200, &receipt))
}

fn finish(sql: &impl Sql, grant: &Grant, op: &str, header: &Json) -> Result<Response> {
    let stage = &grant.fence.stage;
    let terminal = receipt(header)?;
    let key = Value::text(stage);
    if sql.query("SELECT 1 FROM v2_writer_work WHERE stage=?1 AND pending=?2 AND head=?3 AND reservations=0",&[key.clone(),Value::text(op),Value::text(header["predecessor_head"].as_str().ok_or_else(corrupt)?)])?.is_empty(){return Err(conflict("incomplete"));}
    publication::clear(sql, header)?;
    sql.exec(
        "UPDATE v2_work_requests SET response=NULL WHERE operation=?1 AND path='open'",
        &[Value::text(op)],
    )?;
    let bytes = storage::encode(&terminal)?;
    sql.exec(
        "INSERT INTO v2_results(operation,receipt) VALUES(?1,?2)",
        &[Value::text(op), bytes.clone()],
    )?;
    sql.exec("UPDATE v2_writer_work SET receipt=?2 WHERE stage=?1", &[key, bytes])?;
    operation::free(sql, stage, op)?;
    if grant.mode == Mode::Active {
        storage::settle(sql, stage)?;
    }
    completed(grant, terminal)
}

fn close(sql: &impl Sql, op: &str, mut header: Json) -> Result<()> {
    let phase = header.get_mut("phase").ok_or_else(corrupt)?;
    if !matches!(phase.as_str(), Some("aborting" | "releasing" | "released")) {
        *phase = json!("aborting");
        operation::save(sql, &header)?;
        // A delayed request can still be compared by fingerprint, but a
        // cached write response must not reopen a closed admission.
        sql.exec(
            "UPDATE v2_work_requests SET response=NULL WHERE operation=?1",
            &[Value::text(op)],
        )?;
    }
    Ok(())
}

pub(super) fn handle(sql: &impl Sql, grant: &Grant, path: &str, body: &Json) -> Result<Response> {
    let op = body["operation"].as_str().ok_or_else(bad_request)?;
    let finish_request = path == "abort/finish";
    if body.as_object().map(|m| m.len()) != Some(if finish_request { 2 } else { 3 })
        || (!finish_request && body.get("manifest").is_none() && body.get("predecessor").is_none())
    {
        return Err(bad_request());
    }
    if let Some(r) = publication::result(sql, op)? {
        if let Receipt::Abort { head, .. } = &r
            && body.get("predecessor").is_some_and(|v| v != head)
        {
            return Err(conflict("stale_plan"));
        }
        if let Some(id) = body.get("manifest") {
            let hash = if let Some(audit) = reclaim::audit(sql, op)? {
                audit.get("manifest").and_then(Json::as_str).ok_or_else(corrupt)?.to_owned()
            } else {
                checkpoint::id(&checkpoint::load(sql, op)?.1)?
            };
            if *id != hash {
                return Err(conflict("manifest_mismatch"));
            }
        }
        return completed(grant, r);
    }
    let header = operation::load(sql, grant, op)?;
    let phase = header.get("phase").and_then(Json::as_str).ok_or_else(corrupt)?;
    if finish_request {
        if phase != "released" {
            return Err(conflict("incomplete"));
        }
        return finish(sql, grant, op, &header);
    }
    if let Some(id) = body.get("predecessor")
        && Some(id) != header.get("predecessor_head")
    {
        return Err(conflict("stale_plan"));
    }
    if let Some(id) = body.get("manifest")
        && *id != checkpoint::id(&checkpoint::load(sql, op)?.1)?
    {
        return Err(conflict("manifest_mismatch"));
    }
    if matches!(phase, "installing" | "published" | "completed") {
        return Err(conflict("decided"));
    }
    if let Some(proof) = waiting(sql, op)? {
        return Ok(arbitrate(grant, op, proof));
    }
    if matches!(phase, "aborting" | "releasing" | "released") {
        return claim::unused::abort(sql, grant, op);
    }
    if phase == "opening" && !capacity::release::charged(sql, grant, op)? {
        return finish(sql, grant, op, &header);
    }
    let applied = effects(sql, op)?;
    if phase == "preparing"
        && verify::progress(sql, op)?.get("phase").and_then(Json::as_str) == Some("verified")
    {
        let (_, m) = checkpoint::load(sql, op)?;
        if m.get("delta_root").is_some_and(|v| !v.is_null()) {
            return Ok(arbitrate(grant, op, proof(sql, &header, Some(&m), applied)?));
        }
    }
    if applied {
        return Err(conflict("recovery_required"));
    }
    // A pre-prepare abort has no eligible competing candidate. Close the
    // stage first, but retain all claims until the registry acknowledges.
    if matches!(phase, "reserved" | "applying" | "recovering" | "checkpointed" | "preparing")
        && !checkpoint::only_updates(sql, op)?
    {
        let proof = proof(sql, &header, None, false)?;
        close(sql, op, header)?;
        sql.exec(
            "INSERT INTO v2_abort_pending(operation,proof) VALUES(?1,?2)",
            &[Value::text(op), storage::encode(&proof)?],
        )?;
        return Ok(arbitrate(grant, op, proof));
    }
    close(sql, op, header)?;
    claim::unused::abort(sql, grant, op)
}

pub(super) fn participant(
    sql: &impl Sql,
    grant: &Grant,
    op: &str,
    proof_input: Option<&Proof>,
    stage: bool,
) -> Result<Response> {
    let p = proof_input.ok_or_else(|| conflict("missing_proof"))?;
    if p.admission != Admission::Closed {
        return Err(conflict("not_frozen"));
    }
    if p.unresolved != 0 {
        return Err(conflict("outcome_unknown"));
    }
    if !stage {
        let locator = current(sql, &grant.fence)?.binding.locator;
        let snapshot = storage::snapshot(sql, &grant.fence.stage)?;
        if publication::decided(sql, &grant.fence.stage, op)? {
            return Err(conflict("decided"));
        }
        if p.applied {
            return Err(conflict("recovery_required"));
        }
        if p.operation != op
            || p.stage != grant.fence.stage
            || p.ownership_epoch != snapshot.ownership_epoch
            || snapshot.pending.as_deref().is_some_and(|prior| prior != op)
        {
            return Err(conflict("stale_owner"));
        }
        if p.membership_generation != capacity::require_admitted(sql, grant, op)? {
            return Err(conflict("stale_owner"));
        }
        publication::choose_abort(sql, &p.stage, op, p)?;
        claim::copy::abort(sql, &p.stage, op, false)?;
        return Ok(send(
            Some(&locator),
            Action::Abort { grant: grant.clone(), operation: op.into(), proof: Some(p.clone()) },
        ));
    }
    let header = operation::load(sql, grant, op)?;
    if p.candidate.is_some() {
        let (_, m) = checkpoint::load(sql, op)?;
        if proof(sql, &header, Some(&m), effects(sql, op)?)? != *p || p.applied {
            return Err(conflict("ack_mismatch"));
        }
        close(sql, op, header)?;
    } else {
        if waiting(sql, op)?.as_ref() != Some(p) {
            return Err(conflict("ack_mismatch"));
        }
        sql.exec("DELETE FROM v2_abort_pending WHERE operation=?1", &[Value::text(op)])?;
    }
    claim::copy::abort(sql, &p.stage, op, true)?;
    claim::unused::abort(sql, grant, op)
}
