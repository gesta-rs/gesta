//! Reserve a new physical identity without replacing the live declaration.
//! Only the complete prior claim digest crosses the stage/registry boundary.
use super::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(in super::super) struct Proposal {
    pub(in super::super) operation: String,
    resource: String,
    instance: String,
    prior: String,
    keep: bool,
}

fn stale() -> Failure {
    conflict("stale_owner")
}
fn answer(instance: &str) -> Response {
    Response::json(200, &json!({"reserved":instance}))
}

pub(in super::super) fn reserve(
    sql: &impl Sql,
    grant: &Grant,
    body: &Json,
    owners: &existing::Owners,
) -> Result<Response> {
    let text = |key: &str| body[key].as_str().ok_or_else(bad_request);
    let op = text("operation")?;
    let resource = text("resource")?;
    let instance = text("instance")?;
    let expected = body.get("expected").ok_or_else(bad_request)?;
    if body.as_object().map(|m| m.len()) != Some(5) || !work::valid(resource) {
        return Err(bad_request());
    }
    let header = ready(sql, grant, op)?;
    schema(sql)?;
    let args = [Value::text(op), Value::text(resource), Value::text(instance)];
    if !sql
        .query("SELECT 1 FROM v2_reductions WHERE operation=?1 AND resource=?2", &args[..2])?
        .is_empty()
    {
        return Err(conflict("retired"));
    }
    let rows=sql.query("SELECT d.action,old.instance FROM v2_dispatches d LEFT JOIN v2_dispatches old
        ON old.operation=d.operation AND old.dispatch=d.requires_id
        WHERE d.operation=?1 AND d.resource=?2 AND d.instance=?3 AND d.action IN ('replace_create_first','create_replacement')",&args)?;
    let Some([Value::Text(action), old]) = rows.first().map(Vec::as_slice) else {
        return Err(conflict("outside_scope"));
    };
    let keep = action == "replace_create_first";
    let current = expected.pointer("/instances/0/id").and_then(Json::as_str).ok_or_else(stale)?;
    if !keep && old.as_str() != Some(current) {
        return Err(stale());
    }
    owners.check_copy(sql, &header, resource, instance, action)?;
    let prior = existing::hash(expected)?;
    if owners.claims.get(resource) != Some(&prior) {
        return Err(stale());
    }
    let prior_row = sql.query(
        "SELECT confirmed FROM v2_replacements WHERE operation=?1 AND resource=?2 AND instance=?3",
        &args,
    )?;
    if let Some(row) = prior_row.first() {
        if row.first().and_then(Value::as_u64) == Some(1) {
            return Ok(answer(instance));
        }
    } else {
        if grant.mode != Mode::Active {
            return Err(conflict("recovery_only"));
        }
        if sql.query("INSERT OR IGNORE INTO v2_replacements(operation,resource,instance,confirmed)
            SELECT ?1,?2,?3,0 WHERE NOT EXISTS(SELECT 1 FROM v2_declarations WHERE instance=?3) RETURNING 1",&args)?.is_empty(){return Err(conflict("id_collision"));}
        sql.exec(
            "UPDATE v2_writer_work SET reservations=reservations+1 WHERE stage=?1",
            &[Value::text(&grant.fence.stage)],
        )?;
    }
    let proposal = Proposal {
        operation: op.into(),
        resource: resource.into(),
        instance: instance.into(),
        prior,
        keep,
    };
    Ok(send(None, Action::Replace { grant: grant.clone(), proposal }))
}

pub(super) fn registry(sql: &impl Sql) -> Result<()> {
    sql.exec("CREATE TABLE IF NOT EXISTS v2_released_instances(stage TEXT NOT NULL,operation TEXT NOT NULL,
        resource TEXT NOT NULL,receipt BLOB NOT NULL,PRIMARY KEY(stage,operation,resource))",&[])?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_copy_claims(instance TEXT PRIMARY KEY,stage TEXT NOT NULL,
        resource TEXT NOT NULL,operation TEXT NOT NULL,prior TEXT NOT NULL,status TEXT NOT NULL,
        UNIQUE(stage,operation,resource))",
        &[],
    )?;
    Ok(())
}

pub(in super::super) fn participant(
    sql: &impl Sql,
    grant: &Grant,
    stage_side: bool,
    p: &Proposal,
) -> Result<Response> {
    let stage = &grant.fence.stage;
    let op = &p.operation;
    let args = [Value::text(op), Value::text(&p.resource), Value::text(&p.instance)];
    if stage_side {
        ready(sql, grant, op)?;
        if sql.query("UPDATE v2_replacements SET confirmed=1 WHERE operation=?1 AND resource=?2 AND instance=?3 RETURNING 1",&args)?.is_empty(){return Err(conflict("reservation_mismatch"));}
        return Ok(answer(&p.instance));
    }
    let locator = current(sql, &grant.fence)?.binding.locator;
    capacity::require_admitted(sql, grant, op)?;
    publication::open_gate(sql, stage)?;
    if publication::decided(sql, stage, op)? {
        return Err(conflict("decided"));
    }
    if !sql
        .query(
            "SELECT 1 FROM v2_abort_choices WHERE stage=?1 AND operation=?2",
            &[Value::text(stage), Value::text(op)],
        )?
        .is_empty()
    {
        return Err(conflict("aborting"));
    }
    let owner = shadow::current_owner(sql, stage, &p.resource)?.ok_or_else(stale)?;
    if existing::hash(&owner)? != p.prior {
        return Err(stale());
    }
    let old = owner.pointer("/instances/0/id").and_then(Json::as_str).ok_or_else(stale)?;
    registry_schema(sql)?;
    if !sql
        .query(
            "SELECT 1 FROM v2_released_instances WHERE stage=?1 AND operation=?2 AND resource=?3",
            &[Value::text(stage), Value::text(op), Value::text(&p.resource)],
        )?
        .is_empty()
    {
        return Err(conflict("retired"));
    }
    if sql
        .query(
            "SELECT 1 FROM v2_claims WHERE stage=?1 AND resource=?2 AND instance=?3
        AND owner_generation=?4 AND status='installed'",
            &[
                Value::text(stage),
                Value::text(&p.resource),
                Value::text(old),
                Value::int(owner.get("owner_generation").and_then(Json::as_u64).ok_or_else(stale)?),
            ],
        )?
        .is_empty()
    {
        return Err(stale());
    }
    let status = if p.keep { "create_first" } else { "delete_first" };
    let [op, resource, instance] = args;
    let key = [op, resource, instance, Value::text(stage), Value::text(old), Value::text(status)];
    if sql.query("SELECT 1 FROM v2_copy_claims WHERE operation=?1 AND resource=?2 AND instance=?3 AND stage=?4 AND prior=?5 AND status=?6",&key)?.is_empty(){
        if sql.query("INSERT OR IGNORE INTO v2_copy_claims(operation,resource,instance,stage,prior,status)
            SELECT ?1,?2,?3,?4,?5,?6 WHERE NOT EXISTS(SELECT 1 FROM v2_claims WHERE instance=?3) RETURNING 1",&key)?.is_empty(){return Err(conflict("id_collision"));}
        sql.exec("UPDATE v2_writer_work SET reservations=reservations+1,pending=?2 WHERE stage=?1",&[Value::text(stage),Value::text(&p.operation)])?;
    }
    Ok(send(Some(&locator), Action::Replace { grant: grant.clone(), proposal: p.clone() }))
}

pub(in super::super) fn abort(sql: &impl Sql, stage: &str, op: &str, local: bool) -> Result<()> {
    let args = [Value::text(stage), Value::text(op)];
    let release = if local {
        schema(sql)?;
        "DELETE FROM v2_replacements WHERE operation=?2 RETURNING 1"
    } else {
        registry(sql)?;
        "DELETE FROM v2_copy_claims WHERE stage=?1 AND operation=?2 AND status IN ('create_first','delete_first') RETURNING 1"
    };
    let count = sql.query(release, &args)?.len();
    if count != 0 {
        sql.exec(
            "UPDATE v2_writer_work SET reservations=reservations-?2 WHERE stage=?1",
            &[Value::text(stage), Value::int(count as u64)],
        )?;
    }
    Ok(())
}

pub(super) fn install(sql: &impl Sql, stage: &str, op: &str) -> Result<()> {
    let key = [Value::text(stage), Value::text(op)];
    // A second creation cannot reuse an outstanding predecessor. Promote the
    // proposed slot and keep the old one reserved until a later cleanup.
    sql.exec("UPDATE v2_claims AS c SET instance=r.instance,operation=?2 FROM v2_copy_claims r
        JOIN v2_owner_changes o USING(stage,resource) JOIN v2_owner_heads h USING(stage,generation)
        WHERE r.stage=?1 AND r.operation=?2 AND r.status IN ('create_first','delete_first')
        AND json_extract(CAST(o.claim AS TEXT),'$.instances[0].id')=r.instance
        AND c.stage=r.stage AND c.resource=r.resource AND c.instance=r.prior AND c.status='installed'",&key)?;
    sql.exec("UPDATE v2_copy_claims AS r SET instance=prior,status='outstanding'
        WHERE stage=?1 AND operation=?2 AND status='create_first'
        AND EXISTS(SELECT 1 FROM v2_claims c WHERE c.resource=r.resource AND c.instance=r.instance AND c.operation=?2)",&key)?;
    sql.exec("DELETE FROM v2_copy_claims WHERE stage=?1 AND operation=?2 AND status IN ('create_first','delete_first')",&key)?;
    // A retained instance is no longer managed but must not become eligible
    // for disposal in a subsequent cleanup of a different copy.
    sql.exec(
        "UPDATE v2_copy_claims AS r SET status='retained' FROM v2_owner_changes c
        JOIN v2_owner_heads h USING(stage,generation)
        WHERE c.stage=?1 AND r.stage=c.stage AND c.resource=r.resource AND r.status='outstanding'
        AND json_extract(CAST(c.disposition AS TEXT),'$.action')='retained'
        AND json_extract(CAST(c.disposition AS TEXT),'$.instance')=r.instance",
        &key[..1],
    )?;
    sql.exec("DELETE FROM v2_copy_claims AS r WHERE r.stage=?1 AND r.status='outstanding'
        AND r.operation<>?2 AND EXISTS(
        SELECT 1 FROM v2_owner_changes c JOIN v2_owner_heads h USING(stage,generation)
        WHERE c.stage=r.stage AND c.resource=r.resource AND json_extract(CAST(c.claim AS TEXT),'$.operation')=?2
        AND NOT EXISTS(SELECT 1 FROM json_each(CAST(c.claim AS TEXT),'$.instances') i WHERE json_extract(i.value,'$.id')=r.instance))",&key)?;
    Ok(())
}
