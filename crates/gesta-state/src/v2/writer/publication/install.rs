use super::*;

fn mark(sql: &impl Sql, header: &mut Json, phase: &str) -> Result<()> {
    *header.get_mut("phase").ok_or_else(corrupt)? = json!(phase);
    operation::save(sql, header)
}

fn swap(sql: &impl Sql, m: &Json, next_epoch: u64) -> Result<()> {
    let epoch = epoch(m)?;
    let args = [
        Value::text(m["stage"].as_str().ok_or_else(corrupt)?),
        Value::text(m["operation"].as_str().ok_or_else(corrupt)?),
        Value::text(m["predecessor_head"].as_str().ok_or_else(corrupt)?),
        Value::int(epoch),
        Value::text(m["candidate_head"].as_str().ok_or_else(corrupt)?),
        Value::int(next_epoch),
    ];
    if sql.query("UPDATE v2_writer_work SET head=?5,ownership_epoch=?6 WHERE stage=?1 AND pending=?2 AND head=?3 AND ownership_epoch=?4 RETURNING 1",&args)?.is_empty(){return Err(conflict("stale_plan"))}
    reclaim::swap(
        sql,
        args[0].as_str().ok_or_else(corrupt)?,
        args[2].as_str().ok_or_else(corrupt)?,
        args[4].as_str().ok_or_else(corrupt)?,
    )?;
    Ok(())
}

pub(in super::super) fn clear(sql: &impl Sql, ck: &Json) -> Result<()> {
    if ck["dirty"].get("root").is_none_or(Json::is_null) {
        return Ok(());
    }
    let generation = ck.pointer("/dirty/generation").and_then(Json::as_u64).ok_or_else(corrupt)?;
    let args = [
        Value::text(ck["stage"].as_str().ok_or_else(corrupt)?),
        Value::int(generation),
        Value::text(ck.pointer("/dirty/root").and_then(Json::as_str).ok_or_else(corrupt)?),
        Value::int(generation.checked_add(1).filter(|n| *n <= MAX).ok_or_else(corrupt)?),
    ];
    if sql.query("UPDATE v2_dirty SET generation=?4,root=NULL WHERE stage=?1 AND generation=?2 AND root=?3 RETURNING 1",&args)?.is_empty(){return Err(corrupt().into())}
    Ok(())
}

fn complete(sql: &impl Sql, grant: &Grant, m: &Json, header: &mut Json) -> Result<Response> {
    let r = receipt(m)?;
    let stage = m["stage"].as_str().ok_or_else(corrupt)?;
    let op = m["operation"].as_str().ok_or_else(corrupt)?;
    sql.exec(
        "INSERT INTO v2_results(operation,receipt) VALUES(?1,?2)",
        &[Value::text(op), storage::encode(&r)?],
    )?;
    sql.exec(
        "UPDATE v2_writer_work SET receipt=?2 WHERE stage=?1",
        &[Value::text(stage), storage::encode(&r)?],
    )?;
    mark(sql, header, "completed")?;
    completed(grant, r, m)
}

pub(super) fn local(
    sql: &impl Sql,
    grant: &Grant,
    ck: &Json,
    m: &Json,
    mut header: Json,
) -> Result<Response> {
    swap(sql, m, epoch(m)?)?;
    clear(sql, ck)?;
    complete(sql, grant, m, &mut header)
}

pub(super) fn handle(sql: &impl Sql, grant: &Grant, op: &str, step: &Step) -> Result<Response> {
    if let Some(r) = result(sql, op)? {
        if grant.mode == Mode::RecoveryOnly {
            return replay(sql, grant, op, r);
        }
        return Ok(Response::json(200, &r));
    }
    let mut header = operation::load(sql, grant, op)?;
    let (ck, manifest) = checkpoint::load(sql, op)?;
    let m = &manifest;
    let phase = header.get("phase").and_then(Json::as_str).ok_or_else(corrupt)?;
    let hash = checkpoint::id(m)?;
    match step {
        Step::Install(decision) => {
            let sequence = decision["gate_sequence"].as_u64().ok_or_else(corrupt)?;
            if decision["manifest"] != hash
                || decision["stage"] != m["stage"]
                || decision["revision"] != m["revision"]
                || decision["operation"] != op
                || decision["phase"] != "decided"
            {
                return Err(conflict("ack_mismatch"));
            }
            let objects = crate::v2::objects::Objects::open(sql, &grant.fence.stage)?;
            let bytes = objects.get("head", m["candidate_head"].as_str().ok_or_else(corrupt)?)?;
            let head: Json = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
            let installed_epoch = epoch(&head)?;
            let ack = stage_ack(m, sequence, installed_epoch, true)?;
            match phase {
                "preparing" => {
                    verify::proven(sql, op, &hash)?;
                    swap(sql, m, installed_epoch)?;
                    sql.exec(
                        "INSERT INTO v2_installs(operation,sequence,ack) VALUES(?1,?2,?3)",
                        &[Value::text(op), Value::int(sequence), storage::encode(&ack)?],
                    )?;
                    mark(sql, &mut header, "installing")?;
                }
                "installing" | "published" => {
                    let (_, prior) = installed(sql, op)?;
                    if prior != ack {
                        return Err(conflict("ack_mismatch"));
                    }
                }
                _ => return Err(conflict("invalid_phase")),
            }
            Ok(forward(grant, op, None, Step::Begin(ack)))
        }
        Step::Publish { sequence, ack } => {
            let (installed, installation) = installed(sql, op)?;
            if installed != *sequence || *ack != owner_ack(m)? {
                return Err(conflict("ack_mismatch"));
            }
            let reply = stage_ack(m, *sequence, epoch(&installation)?, false)?;
            if phase == "installing" {
                clear(sql, &ck)?;
                claim::schema(sql)?;
                sql.exec("UPDATE v2_declarations SET status='published' WHERE operation=?1 AND status='reserved' AND confirmed=1 AND EXISTS (SELECT 1 FROM v2_published_members p WHERE p.operation=?1 AND p.resource=v2_declarations.resource)",&[Value::text(op)])?;
                // Release the typed key only after the registry has made the
                // exact deletion visible. The logical id is never allocatable again.
                sql.exec("INSERT INTO v2_retired(resource,operation)
                    SELECT c.resource,p.operation FROM v2_published_members p JOIN v2_declarations c USING(resource)
                    WHERE p.operation=?1 AND c.status='published' AND json_type(CAST(p.delta AS TEXT),'$.after')='null'",
                    &[Value::text(op)])?;
                sql.exec(
                    "DELETE FROM v2_declarations WHERE status='published'
                    AND resource IN (SELECT resource FROM v2_retired WHERE operation=?1)",
                    &[Value::text(op)],
                )?;
                sql.exec("UPDATE v2_declarations AS c SET operation=?1,instance=r.instance
                    FROM v2_replacements r JOIN v2_published_members p USING(operation,resource)
                    WHERE r.operation=?1 AND r.confirmed=1 AND c.resource=r.resource AND c.status='published'
                    AND json_extract(CAST(p.delta AS TEXT),'$.after.instances[0].id')=r.instance",&[Value::text(op)])?;
                sql.exec("DELETE FROM v2_replacements WHERE operation=?1", &[Value::text(op)])?;
                // Cleanup and retention preserve the typed key and generation
                // but the next dispatch must match the reduced owner.
                sql.exec(
                    "UPDATE v2_declarations SET operation=?1 WHERE status='published'
                      AND resource IN (SELECT p.resource FROM v2_published_members p
                         JOIN v2_dispatches d USING(operation,resource)
                         WHERE p.operation=?1 AND d.action IN ('retain','cleanup'))",
                    &[Value::text(op)],
                )?;
                mark(sql, &mut header, "published")?;
            } else if phase != "published" {
                return Err(conflict("invalid_phase"));
            }
            Ok(forward(grant, op, None, Step::Reopen(reply)))
        }
        Step::Finish(gate) => {
            let (sequence, installation) = installed(sql, op)?;
            let mut expected = stage_ack(m, sequence, epoch(&installation)?, false)?;
            let fields = expected.as_object_mut().ok_or_else(corrupt)?;
            fields.insert("gate".into(), json!("open"));
            fields.insert("gate_sequence".into(), json!(next(sequence)?));
            if phase != "published" || *gate != expected {
                return Err(conflict("ack_mismatch"));
            }
            complete(sql, grant, m, &mut header)
        }
        _ => Err(bad_request()),
    }
}

fn installed(sql: &impl Sql, op: &str) -> Result<(u64, Json)> {
    let rows =
        sql.query("SELECT sequence,ack FROM v2_installs WHERE operation=?1", &[Value::text(op)])?;
    let Some([seq, ack]) = rows.first().map(Vec::as_slice) else {
        return Err(conflict("not_installed"));
    };
    Ok((seq.as_u64().ok_or_else(corrupt)?, storage::decode(ack)?))
}
