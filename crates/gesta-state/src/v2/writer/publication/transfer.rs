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

pub(super) fn fetch(sql: &impl Sql, grant: &Grant, op: &str, cursor: &Json) -> Result<Response> {
    let header = operation::load(sql, grant, op)?;
    let (_, manifest) = checkpoint::load(sql, op)?;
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
        sql.exec(
            "INSERT OR IGNORE INTO v2_published_members(operation,resource,delta) VALUES(?1,?2,?3)",
            &[Value::text(op), Value::text(key), storage::encode(&entry["value"])?],
        )?;
    }
    Ok(forward(grant, op, None, Step::Batch(body)))
}
