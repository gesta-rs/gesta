use super::*;
use crate::sql::Value;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(in super::super) struct Release {
    pub(in super::super) operation: String,
    id: String,
    receipt: Receipt,
}

fn forward_release(grant: &Grant, release: Release, locator: Option<&str>) -> Response {
    send(locator, Action::ReleaseCapacity { grant: grant.clone(), release })
}

fn done() -> Response {
    Response::json(200, &json!({"released":true}))
}

pub(in super::super) fn begin(
    sql: &impl Sql,
    grant: &Grant,
    path: &str,
    body: &Json,
) -> Result<Response> {
    let operation = body["operation"].as_str().ok_or_else(bad_request)?;
    let id = body["id"].as_str().ok_or_else(bad_request)?;
    if body.as_object().map(|b| b.len()) != Some(3) {
        return Err(bad_request());
    }
    let receipt = publication::result(sql, operation)?.ok_or_else(|| conflict("incomplete"))?;
    if grant.mode == Mode::RecoveryOnly && matches!(receipt, Receipt::Publication { .. }) {
        return Err(conflict("incomplete"));
    }
    let debit = ledger::load(sql, grant, operation)?.ok_or_else(|| conflict("missing_charge"))?;
    check_id(&debit.quote.reservation.id, id)?;
    if released(sql, grant, operation)? {
        return Ok(done());
    }
    let mut header = operation::load(sql, grant, operation)?;
    let phase = header.get_mut("phase").ok_or_else(ledger::corrupt)?;
    if !matches!(phase.as_str(), Some("completed" | "aborted" | "releasing")) {
        return Err(conflict("invalid_phase"));
    }
    *phase = json!("releasing");
    operation::save(sql, &header)?;
    if path == "capacity/begin-release" {
        return Ok(Response::json(
            200,
            &json!({"stage":grant.fence.stage,"operation":operation,"id":id,"phase":"releasing"}),
        ));
    }
    Ok(forward_release(
        grant,
        Release { operation: operation.into(), id: id.into(), receipt },
        None,
    ))
}

pub(super) fn released(sql: &impl Sql, grant: &Grant, op: &str) -> Result<bool> {
    Ok(!sql
        .query(
            "SELECT 1 FROM v2_capacity WHERE stage=?1 AND operation=?2 AND released=1",
            &[Value::text(&grant.fence.stage), Value::text(op)],
        )?
        .is_empty())
}

pub(in super::super) fn apply(
    sql: &impl Sql,
    grant: &Grant,
    release: &Release,
    stage_side: bool,
) -> Result<Response> {
    let stage = &grant.fence.stage;
    let op = &release.operation;
    let debit = ledger::load(sql, grant, op)?.ok_or_else(|| conflict("missing_charge"))?;
    let r = debit.quote.reservation;
    check_id(&r.id, &release.id)?;
    let reply = if stage_side {
        done()
    } else {
        forward_release(grant, release.clone(), Some(&current(sql, &grant.fence)?.binding.locator))
    };
    if released(sql, grant, op)? {
        return Ok(reply);
    }
    let work = storage::snapshot(sql, stage)?;
    if work.pending.as_ref().is_some_and(|prior| prior != op) {
        return Err(conflict("wrong_operation"));
    }
    if work.pending.is_some() && work.receipt.as_ref() != Some(&release.receipt) {
        return Err(conflict("ack_mismatch"));
    }
    if stage_side {
        let header = operation::load(sql, grant, op)?;
        if header.get("phase").and_then(Json::as_str) != Some("releasing") {
            return Err(conflict("ack_mismatch"));
        }
    } else if !sql
        .query(
            "SELECT 1 FROM v2_writer_work WHERE stage=?1 AND decision_head IS NOT NULL",
            &[Value::text(stage)],
        )?
        .is_empty()
    {
        return Err(conflict("incomplete"));
    }
    let bytes = if stage_side { r.stage_bytes } else { r.index_bytes };
    if sql.query("UPDATE v2_capacity_pool SET used=used-?1 WHERE singleton=1 AND used>=?1 RETURNING used",&[Value::int(bytes)])?.is_empty(){return Err(ledger::corrupt().into())}
    let args = [Value::text(stage), Value::text(op)];
    sql.exec("UPDATE v2_capacity SET released=1 WHERE stage=?1 AND operation=?2", &args)?;
    sql.exec(
        "UPDATE v2_writer_work SET reservations=0,pending=?2,receipt=?3 WHERE stage=?1",
        &[Value::text(stage), Value::text(op), storage::encode(&release.receipt)?],
    )?;
    if stage_side {
        operation::free(sql, stage, op)?;
    }
    if grant.mode == Mode::Active {
        storage::settle(sql, stage)?;
    }
    Ok(reply)
}
