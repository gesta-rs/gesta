use super::*;
use crate::sql::Value;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(in super::super) struct Release {
    pub(in super::super) operation: String,
    id: String,
    receipt: Receipt,
}

impl Release {
    fn forward(&self, grant: &Grant, locator: Option<&str>) -> Response {
        send(locator, Action::ReleaseCapacity { grant: grant.clone(), release: self.clone() })
    }
    fn done(&self) -> Response {
        match self.receipt {
            Receipt::Publication { .. } => Response::json(200, &json!({"released":true})),
            Receipt::Abort { .. } => {
                Response::json(200, &json!({"operation":self.operation,"phase":"released"}))
            }
        }
    }
}

pub(in super::super) fn charged(sql: &impl Sql, grant: &Grant, op: &str) -> Result<bool> {
    ledger::schema(sql)?;
    Ok(ledger::load(sql, grant, op)?.is_some())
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
    let terminal = publication::result(sql, operation)?;
    let aborting =
        path == "abort/release" || (path == "capacity/begin-release" && terminal.is_none());
    if aborting && abort::waiting(sql, operation)?.is_some() {
        return Err(conflict("incomplete"));
    }
    if !aborting
        && (grant.mode == Mode::RecoveryOnly
            || !matches!(terminal, Some(Receipt::Publication { .. })))
    {
        return Err(conflict("incomplete"));
    }
    let mut header =
        if terminal.is_none() { Some(operation::load(sql, grant, operation)?) } else { None };
    let receipt = match (terminal, header.as_ref()) {
        (Some(r), _) if matches!(r, Receipt::Abort { .. }) == aborting => r,
        (None, Some(h))
            if aborting
                && matches!(
                    h.get("phase").and_then(Json::as_str),
                    Some("aborting" | "releasing" | "released")
                ) =>
        {
            abort::receipt(h)?
        }
        _ => return Err(conflict("incomplete")),
    };
    ledger::schema(sql)?;
    let debit = ledger::load(sql, grant, operation)?.ok_or_else(|| conflict("missing_charge"))?;
    check_id(&debit.quote.reservation.id, id)?;
    let release = Release { operation: operation.into(), id: id.into(), receipt };
    if released(sql, grant, operation)? {
        return Ok(release.done());
    }
    if aborting {
        only_charge(sql, grant, 1)?;
    }
    let mut header = match header.take() {
        Some(h) => h,
        None => operation::load(sql, grant, operation)?,
    };
    let phase = header.get_mut("phase").ok_or_else(ledger::corrupt)?;
    if !matches!(phase.as_str(), Some("completed" | "aborting" | "releasing")) {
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
    Ok(send(None, Action::ReleaseCapacity { grant: grant.clone(), release }))
}

fn only_charge(sql: &impl Sql, grant: &Grant, count: u64) -> Result<()> {
    if sql.query("SELECT 1 FROM v2_writer_work WHERE stage=?1 AND reservations=?2 AND decision_head IS NULL",&[Value::text(&grant.fence.stage),Value::int(count)])?.is_empty(){return Err(conflict("incomplete"));}
    Ok(())
}

pub(super) fn released(sql: &impl Sql, grant: &Grant, op: &str) -> Result<bool> {
    Ok(!sql
        .query(
            "SELECT 1 FROM v2_capacity WHERE stage=?1 AND operation=?2 AND released=1
        UNION ALL SELECT 1 FROM v2_capacity_void WHERE stage=?1 AND operation=?2",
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
    let args = [Value::text(stage), Value::text(op)];
    let aborting = matches!(release.receipt, Receipt::Abort { .. });
    let reply = if stage_side {
        release.done()
    } else {
        release.forward(grant, Some(&current(sql, &grant.fence)?.binding.locator))
    };
    ledger::schema(sql)?;
    let Some(debit) = ledger::load(sql, grant, op)? else {
        // The stage debit can exist without an index debit. Retire the request
        // before acknowledging, so a delayed charge cannot consume the pool.
        if stage_side || !aborting {
            return Err(conflict("missing_charge"));
        }
        let prior = sql.query(
            "SELECT reservation FROM v2_capacity_void WHERE stage=?1 AND operation=?2",
            &args,
        )?;
        if let Some(id) = prior.first().and_then(|r| r.first()).and_then(Value::as_str) {
            check_id(id, &release.id)?;
        } else {
            only_charge(sql, grant, 0)?;
            let [stage, op] = args;
            sql.exec(
                "INSERT INTO v2_capacity_void(stage,operation,reservation) VALUES(?1,?2,?3)",
                &[stage, op, Value::text(&release.id)],
            )?;
        }
        return Ok(reply);
    };
    let r = debit.quote.reservation;
    check_id(&r.id, &release.id)?;
    if released(sql, grant, op)? {
        return Ok(reply);
    }
    let work = storage::snapshot(sql, stage)?;
    if work.pending.as_ref().is_some_and(|prior| prior != op) {
        return Err(conflict("wrong_operation"));
    }
    if aborting {
        only_charge(sql, grant, 1)?;
    } else if work.pending.is_some() && work.receipt.as_ref() != Some(&release.receipt) {
        return Err(conflict("ack_mismatch"));
    }
    let header = if stage_side {
        let header = operation::load(sql, grant, op)?;
        if header.get("phase").and_then(Json::as_str) != Some("releasing")
            || (aborting && abort::receipt(&header)? != release.receipt)
        {
            return Err(conflict("ack_mismatch"));
        }
        Some(header)
    } else {
        if !sql
            .query(
                "SELECT 1 FROM v2_writer_work WHERE stage=?1 AND decision_head IS NOT NULL",
                &args[..1],
            )?
            .is_empty()
        {
            return Err(conflict("incomplete"));
        }
        None
    };
    let bytes = if stage_side { r.stage_bytes } else { r.index_bytes };
    if sql.query("UPDATE v2_capacity_pool SET used=used-?1 WHERE singleton=1 AND used>=?1 RETURNING used",&[Value::int(bytes)])?.is_empty(){return Err(ledger::corrupt().into());}
    sql.exec("UPDATE v2_capacity SET released=1 WHERE stage=?1 AND operation=?2", &args)?;
    if aborting {
        sql.exec(
            "UPDATE v2_writer_work SET reservations=reservations-1 WHERE stage=?1",
            &args[..1],
        )?;
        if let Some(mut header) = header {
            *header.get_mut("phase").ok_or_else(ledger::corrupt)? = json!("released");
            operation::save(sql, &header)?;
        } else {
            // No registry decision can be proposed after this point. The stage
            // retains its pending opening until it actually records the abort.
            storage::settle(sql, stage)?;
        }
    } else {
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
    }
    Ok(reply)
}
