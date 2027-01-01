use super::*;
use crate::v2::objects::Objects;

pub(super) fn transfer(sql: &impl Sql, grant: &Grant, op: &str, step: &Step) -> Result<Response> {
    let stage = &grant.fence.stage;
    let record = gate::pending(sql, stage, op)?;
    let m = &record.manifest;
    let locator = current(sql, &grant.fence)?.binding.locator;
    let hash = checkpoint::id(m)?;
    match step {
        Step::Begin(ack) => {
            if *ack != stage_ack(m, record.sequence, epoch(ack)?, true)? {
                return Err(conflict("ack_mismatch"));
            }
            let body = json!({"grant":grant,"ack":ack,"manifest":m,"root_page":null});
            shadow::apply(sql, grant, op, m, "begin_ownership", &body)?;
        }
        Step::Expand(page) => {
            let body = json!({"grant":grant,"operation":op,"root":m["delta_root"],"page":page});
            shadow::apply(sql, grant, op, m, "expand_owners", &body)?;
        }
        Step::Batch(message) => {
            shadow::apply(sql, grant, op, m, "stage_owners", message)?;
        }
        Step::Flip(batches) => {
            let body =
                json!({"grant":grant,"operation":op,"manifest":hash,"expected_batches":batches});
            let ack = shadow::apply(sql, grant, op, m, "publish_owners", &body)?;
            return Ok(forward(
                grant,
                op,
                Some(&locator),
                Step::Publish { sequence: record.sequence, ack },
            ));
        }
        _ => return Err(bad_request()),
    }
    let cursor = shadow::cursor(sql, stage, op)?.ok_or_else(corrupt)?;
    let step = if cursor.get("visible") == Some(&Json::Bool(true)) {
        Step::Publish {
            sequence: record.sequence,
            ack: cursor.get("receipt").ok_or_else(corrupt)?.clone(),
        }
    } else if cursor.get("complete") == Some(&Json::Bool(true)) {
        return Ok(forward(
            grant,
            op,
            None,
            Step::Flip(cursor.get("next_batch").and_then(Json::as_u64).ok_or_else(corrupt)?),
        ));
    } else {
        Step::Fetch(cursor)
    };
    Ok(forward(grant, op, Some(&locator), step))
}

fn prefix(entries: &[Json]) -> Result<usize> {
    let mut length = 2;
    let mut count = 0;
    for entry in entries.iter().take(64) {
        length += usize::from(count != 0) + serde_json::to_vec(entry).map_err(|_| corrupt())?.len();
        if length > 32768 {
            break;
        }
        count += 1;
    }
    if count == 0 {
        return Err(conflict("limit"));
    }
    Ok(count)
}

// A disposition outlives the operation and the predecessor. Pin only its
// sealed version, never the whole checkpoint or all prior evidence.
fn pin_retained(sql: &impl Sql, ck: &Json, disposition: &Json) -> Result<()> {
    let stage = ck["stage"].as_str().ok_or_else(corrupt)?;
    let id = disposition["evidence"].as_str().ok_or_else(corrupt)?;
    let objects = Objects::open(sql, stage)?;
    let entry = checkpoint::lookup(&objects, "evidence_index", &ck["evidence_root"], id)?
        .ok_or_else(corrupt)?;
    let slot = entry.get("value").ok_or_else(corrupt)?;
    let version = slot["version"].as_str().ok_or_else(corrupt)?;
    let length = slot["length"].as_u64().ok_or_else(corrupt)?;
    if objects.length("evidence", version)? as u64 != length {
        return Err(corrupt().into());
    }
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_disposition_pins(
        stage TEXT NOT NULL,evidence TEXT NOT NULL,version TEXT NOT NULL,length INTEGER NOT NULL,
        disposition BLOB NOT NULL,PRIMARY KEY(stage,evidence),UNIQUE(stage,version,evidence))",
        &[],
    )?;
    sql.exec("CREATE TRIGGER IF NOT EXISTS v2_keep_disposition_object BEFORE DELETE ON v2_objects
        WHEN OLD.kind='evidence' AND EXISTS(SELECT 1 FROM v2_disposition_pins WHERE stage=OLD.stage AND version=OLD.id)
        BEGIN SELECT RAISE(IGNORE); END",&[])?;
    sql.exec("CREATE TRIGGER IF NOT EXISTS v2_keep_disposition_chunks BEFORE DELETE ON v2_object_chunks
        WHEN OLD.kind='evidence' AND EXISTS(SELECT 1 FROM v2_disposition_pins WHERE stage=OLD.stage AND version=OLD.id)
        BEGIN SELECT RAISE(IGNORE); END",&[])?;
    if sql.query("INSERT INTO v2_disposition_pins VALUES(?1,?2,?3,?4,?5)
        ON CONFLICT(stage,evidence) DO UPDATE SET disposition=excluded.disposition
        WHERE version=excluded.version AND length=excluded.length AND disposition=excluded.disposition RETURNING 1",
        &[Value::text(stage),Value::text(id),Value::text(version),Value::int(length),storage::encode(disposition)?])?.is_empty(){
        return Err(corrupt().into());
    }
    super::super::reclaim::retain(sql, stage, id, version)?;
    Ok(())
}

pub(super) fn fetch(sql: &impl Sql, grant: &Grant, op: &str, cursor: &Json) -> Result<Response> {
    let header = operation::load(sql, grant, op)?;
    let (ck, manifest) = checkpoint::load(sql, op)?;
    if header.get("phase").and_then(Json::as_str) != Some("installing")
        || cursor["manifest"] != checkpoint::id(&manifest)?
        || cursor["operation"] != op
    {
        return Err(conflict("stale_decision"));
    }
    let id = cursor["page"].as_str().ok_or_else(corrupt)?;
    let page: Json =
        serde_json::from_slice(&Objects::open(sql, &grant.fence.stage)?.get("owner_delta", id)?)
            .map_err(|_| corrupt())?;
    if page.get("kind").and_then(Json::as_str) == Some("branch") {
        return Ok(forward(grant, op, None, Step::Expand(page)));
    }
    let offset =
        cursor["offset"].as_u64().and_then(|n| usize::try_from(n).ok()).ok_or_else(corrupt)?;
    let remaining = page
        .get("entries")
        .and_then(Json::as_array)
        .and_then(|a| a.get(offset..))
        .ok_or_else(corrupt)?;
    let (entries, suffix) = remaining.split_at(prefix(remaining)?);
    let body = json!({"grant":grant,"operation":op,"manifest":cursor["manifest"],"index":cursor["next_batch"],"leaf":id,"limit":64,"offset":offset,"entries":entries,"suffix":(offset==0).then_some(suffix)});
    for entry in entries {
        let key = entry["key"].as_str().ok_or_else(corrupt)?;
        let disposition = entry.pointer("/value/disposition").ok_or_else(corrupt)?;
        if disposition["action"] == "retained" {
            pin_retained(sql, &ck, disposition)?;
        }
        sql.exec(
            "INSERT OR IGNORE INTO v2_published_members(operation,resource,delta) VALUES(?1,?2,?3)",
            &[Value::text(op), Value::text(key), storage::encode(&entry["value"])?],
        )?;
    }
    Ok(forward(grant, op, None, Step::Batch(body)))
}
