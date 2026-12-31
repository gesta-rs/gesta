//! Bind the proposed revision to the current operation, not the writer that happened
//! to finish it. A takeover can continue the same preparation, never replace it.
mod evidence;
mod local;
mod partial;
use super::*;
use crate::sql::Value;
use crate::v2::objects::{Objects, digest};
pub(super) use evidence::{lookup, validate_delta};
pub(super) use local::only_updates;
use serde_json::Value as Json;

fn corrupt() -> SqlError {
    SqlError("invalid publication checkpoint".into())
}
fn schema(sql: &impl Sql) -> Result<()> {
    sql.exec("CREATE TABLE IF NOT EXISTS v2_checkpoints(operation TEXT PRIMARY KEY NOT NULL,checkpoint BLOB NOT NULL,manifest BLOB)",&[])?;
    Ok(())
}

pub(super) fn id(value: &Json) -> Result<String> {
    let bytes = serde_json::to_vec(value).map_err(|_| corrupt())?;
    if bytes.len() > 4096 {
        return Err(refuse(413, "too_large"));
    }
    Ok(digest(&bytes))
}

fn read(sql: &impl Sql, op: &str) -> Result<(Json, Option<Json>)> {
    schema(sql)?;
    let rows = sql.query(
        "SELECT checkpoint,manifest FROM v2_checkpoints WHERE operation=?1",
        &[Value::text(op)],
    )?;
    let Some([checkpoint, manifest]) = rows.first().map(Vec::as_slice) else {
        return Err(conflict("not_prepared"));
    };
    Ok((
        storage::decode(checkpoint)?,
        if *manifest == Value::Null { None } else { Some(storage::decode(manifest)?) },
    ))
}

pub(super) fn load(sql: &impl Sql, op: &str) -> Result<(Json, Json)> {
    let (checkpoint, manifest) = read(sql, op)?;
    Ok((checkpoint, manifest.ok_or_else(|| conflict("not_prepared"))?))
}

fn matches_header(checkpoint: &Json, header: &Json) -> Result<()> {
    let fields = [
        "store",
        "stage",
        "operation",
        "binding_generation",
        "graph_generation",
        "membership_generation",
        "ownership_epoch",
        "predecessor_head",
        "capacity",
        "dirty",
        "plan_root",
        "journal_root",
        "obligations_root",
        "resolution_root",
    ];
    if checkpoint.as_object().map(|v| v.len()) != Some(fields.len() + 4)
        || !["affected", "availability", "evidence_root", "result"]
            .iter()
            .all(|k| checkpoint.get(k).is_some())
    {
        return Err(bad_request());
    }
    for field in fields {
        if checkpoint.get(field) != header.get(field) {
            return Err(conflict(match field {
                "operation" => "wrong_operation",
                "dirty" => "stale_dirty",
                "journal_root" => "stale_journal",
                "obligations_root" => "stale_obligations",
                "resolution_root" => "resolution_conflict",
                _ => "outside_scope",
            }));
        }
    }
    match checkpoint["result"].as_str() {
        Some("partial")
            if !checkpoint["obligations_root"].is_null()
                && !checkpoint["availability"].is_null() =>
        {
            Ok(())
        }
        Some("success" | "maintenance") if checkpoint["obligations_root"].is_null() => Ok(()),
        _ => Err(conflict("incomplete")),
    }
}

fn settled(sql: &impl Sql, op: &str) -> Result<()> {
    journal::schema(sql)?;
    if !sql
        .query(
            "SELECT 1 FROM v2_dispatches d LEFT JOIN v2_resolutions r USING(operation,dispatch)
         LEFT JOIN v2_journal j USING(operation,dispatch) WHERE d.operation=?1 AND
         (r.dispatch IS NULL OR j.unresolved_by IS NOT NULL
             OR (j.dispatch IS NULL AND json_extract(r.entry,'$.mode')='reduced')) LIMIT 1",
            &[Value::text(op)],
        )?
        .is_empty()
    {
        return Err(conflict("incomplete"));
    }
    Ok(())
}

pub(super) fn freeze(sql: &impl Sql, grant: &Grant, body: &Json) -> Result<Response> {
    let op = body["operation"].as_str().ok_or_else(bad_request)?;
    let mut header = operation::load(sql, grant, op)?;
    let ck = &body["checkpoint"];
    matches_header(ck, &header)?;
    if body.get("expected_journal") != ck.get("journal_root") {
        return Err(conflict("stale_journal"));
    }
    if body.as_object().map(|m| m.len()) != Some(4) {
        return Err(bad_request());
    }
    let hash = id(ck)?;
    let receipt = || Response::json(200, &json!({"checkpoint":hash}));
    if header.get("checkpoint").is_some_and(|c| !c.is_null()) {
        return if read(sql, op)?.0 == *ck {
            Ok(receipt())
        } else {
            Err(conflict("checkpoint_conflict"))
        };
    }
    if !matches!(
        header.get("phase").and_then(Json::as_str),
        Some("reserved" | "applying" | "recovering")
    ) {
        return Err(conflict("invalid_phase"));
    }
    settled(sql, op)?;
    obligations::settled(sql, op, ck)?;
    let objects = Objects::open(sql, &grant.fence.stage)?;
    for (field, kind) in [
        ("affected", "affected"),
        ("availability", "availability"),
        ("evidence_root", "evidence_index"),
    ] {
        if !ck[field].is_null() {
            objects.length(kind, ck[field].as_str().ok_or_else(bad_request)?)?;
        }
    }
    if ck["result"] == "partial" {
        partial::frozen(sql, ck)?;
    } else if ck["result"] == "success" && local::only_updates(sql, op)? {
        local::frozen(sql, ck)?;
    }
    schema(sql)?;
    *header.get_mut("checkpoint").ok_or_else(corrupt)? = json!(hash);
    *header.get_mut("phase").ok_or_else(corrupt)? = json!("checkpointed");
    sql.exec(
        "INSERT INTO v2_checkpoints(operation,checkpoint) VALUES(?1,?2)",
        &[Value::text(op), storage::encode(ck)?],
    )?;
    operation::save(sql, &header)?;
    Ok(receipt())
}

fn validate(sql: &impl Sql, ck: &Json, m: &Json) -> Result<()> {
    id(m)?;
    let mismatch = || conflict("manifest_mismatch");
    if m.as_object().map(|m| m.len()) != Some(12)
        || m.get("delta_root").is_none()
        || m["checkpoint"] != id(ck)?
        || ["operation", "stage", "predecessor_head", "membership_generation", "ownership_epoch"]
            .iter()
            .any(|key| m[*key] != ck[*key])
    {
        return Err(mismatch());
    }
    let stage = ck["stage"].as_str().ok_or_else(corrupt)?;
    let objects = Objects::open(sql, stage)?;
    let prior = recovery::predecessor(sql, ck)?;
    let bytes = objects.get("head", m["candidate_head"].as_str().ok_or_else(mismatch)?)?;
    let candidate: Json = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
    let before = |key: &str| prior.get(key).and_then(Json::as_u64).ok_or_else(corrupt);
    let revision = before("revision")?;
    let epoch = before("ownership_epoch")?;
    let deployment = before("deployment")?;
    let changes = !m["delta_root"].is_null();
    // Disposing an outstanding copy changes the registry but preserves the
    // public ownership-generation index and therefore its epoch.
    let advances_epoch = candidate.pointer("/roots/ownership") != prior.pointer("/roots/ownership");
    let advance = |counter, yes| if yes { next(counter) } else { Ok(counter) };
    if m["predecessor"] != revision
        || m["revision"] != next(revision)?
        || candidate.get("revision") != m.get("revision")
        || m["ownership_epoch"] != epoch
        || (advances_epoch && !changes)
        || candidate.get("ownership_epoch").and_then(Json::as_u64)
            != Some(advance(epoch, advances_epoch)?)
        || candidate.get("deployment").and_then(Json::as_u64)
            != Some(advance(deployment, ck["result"] == "success")?)
        || candidate.pointer("/roots/availability") != ck.get("availability")
        || m["acks"] != if changes { json!(["stage", "registry"]) } else { json!(["stage"]) }
    {
        return Err(mismatch());
    }
    if changes {
        objects.length("owner_delta", m["delta_root"].as_str().ok_or_else(mismatch)?)?;
    }
    objects.length("inventory", m["inventory"].as_str().ok_or_else(mismatch)?)?;
    let op = ck["operation"].as_str().ok_or_else(corrupt)?;
    let disposal = !sql
        .query(
            "SELECT 1 FROM v2_effective_dispatches WHERE operation=?1
        AND action IN ('delete','cleanup','retain','replace_create_first','replace_delete_first') LIMIT 1",
            &[Value::text(op)],
        )?
        .is_empty();
    if ck["result"] == "partial" || disposal {
        partial::candidate(sql, ck, m, &prior, &candidate)?;
    }
    if ck["result"] == "success" {
        let local = local::only_updates(sql, op)?;
        if local == changes {
            return Err(conflict("wrong_authority"));
        }
        if local
            && (candidate.pointer("/roots/ownership") != prior.pointer("/roots/ownership")
                || candidate.pointer("/roots/evidence") != prior.pointer("/roots/evidence")
                || (ck["plan_root"].is_null() && candidate.get("roots") != prior.get("roots")))
        {
            return Err(conflict("stale_owner"));
        }
    }
    Ok(())
}

pub(super) fn prepare(sql: &impl Sql, grant: &Grant, body: &Json) -> Result<Response> {
    let manifest = &body["manifest"];
    let op = manifest["operation"].as_str().ok_or_else(bad_request)?;
    let mut header = operation::load(sql, grant, op)?;
    if matches!(
        header.get("phase").and_then(Json::as_str),
        Some("aborting" | "releasing" | "released")
    ) {
        return Err(conflict("aborting"));
    }
    let (ck, prior) = read(sql, op)?;
    if body.as_object().map(|m| m.len()) != Some(3)
        || body["checkpoint"] != ck
        || header.get("checkpoint") != manifest.get("checkpoint")
    {
        return Err(conflict("checkpoint_conflict"));
    }
    matches_header(&ck, &header)?;
    if prior.as_ref().is_some_and(|p| p != manifest) {
        return Err(conflict("manifest_mismatch"));
    }
    if prior.is_none() {
        validate(sql, &ck, manifest)?;
    }
    let cursor = verify::begin(sql, grant, manifest, &ck)?;
    if prior.is_none() {
        *header.get_mut("phase").ok_or_else(corrupt)? = json!("preparing");
        sql.exec(
            "UPDATE v2_checkpoints SET manifest=?2 WHERE operation=?1",
            &[Value::text(op), storage::encode(manifest)?],
        )?;
        operation::save(sql, &header)?;
    }
    Ok(Response::json(200, &cursor))
}
