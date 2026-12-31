//! A stage only installs what the registry has decided. The terminal receipt
//! follows the registry's gate receipt, not the installation or the owner flip.
mod gate;
mod install;
mod transfer;
use super::*;
use crate::sql::Value;
pub(super) use gate::{choose_abort, decided, open_epoch, open_gate};
pub(super) use install::clear;
use serde_json::Value as Json;

#[derive(Debug, Serialize, Deserialize)]
pub(super) enum Step {
    Choose { manifest: Json, resume: bool },
    Install(Json),
    Begin(Json),
    Fetch(Json),
    Expand(Json),
    Batch(Json),
    Flip(u64),
    Publish { sequence: u64, ack: Json },
    Reopen(Json),
    Finish(Json),
}

fn corrupt() -> SqlError {
    SqlError("invalid publication record".into())
}
fn forward(grant: &Grant, op: &str, locator: Option<&str>, step: Step) -> Response {
    send(locator, Action::Publication { grant: grant.clone(), operation: op.into(), step })
}

fn receipt(m: &Json) -> Result<Receipt> {
    Ok(Receipt::Publication {
        stage: m["stage"].as_str().ok_or_else(corrupt)?.into(),
        operation: m["operation"].as_str().ok_or_else(corrupt)?.into(),
        revision: m["revision"].as_u64().ok_or_else(corrupt)?,
        manifest: checkpoint::id(m)?,
    })
}
fn epoch(value: &Json) -> Result<u64> {
    Ok(value["ownership_epoch"].as_u64().ok_or_else(corrupt)?)
}
fn stage_ack(m: &Json, sequence: u64, installed_epoch: u64, participant: bool) -> Result<Json> {
    let prior = epoch(m)?;
    if installed_epoch != prior && installed_epoch != next(prior)? {
        return Err(conflict("ack_mismatch"));
    }
    let mut ack = json!({"stage":m["stage"],"operation":m["operation"],"manifest":checkpoint::id(m)?,"revision":m["revision"],"installed":m["candidate_head"],"gate_sequence":sequence,"ownership_epoch":installed_epoch});
    if participant {
        ack.as_object_mut().ok_or_else(corrupt)?.insert("participant".into(), json!("stage"));
    }
    Ok(ack)
}
fn owner_ack(m: &Json) -> Result<Json> {
    Ok(
        json!({"stage":m["stage"],"operation":m["operation"],"manifest":checkpoint::id(m)?,"revision":m["revision"],"installed":m["delta_root"],"participant":"registry"}),
    )
}

pub(super) fn result(sql: &impl Sql, operation: &str) -> Result<Option<Receipt>> {
    sql.exec("CREATE TABLE IF NOT EXISTS v2_results(operation TEXT PRIMARY KEY NOT NULL,receipt BLOB NOT NULL)",&[])?;
    let rows =
        sql.query("SELECT receipt FROM v2_results WHERE operation=?1", &[Value::text(operation)])?;
    rows.first().and_then(|row| row.first()).map(storage::decode).transpose()
}

fn completed(grant: &Grant, receipt: Receipt, manifest: &Json) -> Result<Response> {
    if grant.mode == Mode::Active {
        return Ok(Response::json(200, &receipt));
    }
    if !receipt.matches(grant) {
        return Err(conflict("wrong_operation"));
    }
    let local_head = if manifest["delta_root"].is_null() {
        Some(manifest["candidate_head"].as_str().ok_or_else(corrupt)?.to_owned())
    } else {
        None
    };
    Ok(send(None, Action::Promote { grant: grant.clone(), receipt, local_head }))
}

fn replay(sql: &impl Sql, grant: &Grant, op: &str, receipt: Receipt) -> Result<Response> {
    if let Some(audit) = reclaim::audit(sql, op)? {
        if !receipt.matches(grant) {
            return Err(conflict("wrong_operation"));
        }
        if !matches!(&receipt,Receipt::Publication{manifest,..} if audit.get("manifest").and_then(Json::as_str)==Some(manifest.as_str()))
        {
            return Err(corrupt().into());
        }
        let local_head = audit.get("local_head").ok_or_else(corrupt)?.as_str().map(str::to_owned);
        return Ok(send(None, Action::Promote { grant: grant.clone(), receipt, local_head }));
    }
    completed(grant, receipt, &checkpoint::load(sql, op)?.1)
}

pub(super) fn handle(
    sql: &impl Sql,
    grant: &Grant,
    path: &str,
    body: &Json,
    owners: &claim::existing::Owners,
) -> Result<Response> {
    let op = body["operation"].as_str().ok_or_else(bad_request)?;
    if body.as_object().map(|m| m.len()) != Some(3) {
        return Err(bad_request());
    }
    if let Some(r) = result(sql, op)? {
        if matches!(r, Receipt::Abort { .. }) {
            return Err(conflict("aborting"));
        }
        if !matches!(&r,Receipt::Publication{manifest,..} if body["manifest"]==*manifest) {
            return Err(conflict("manifest_mismatch"));
        }
        if grant.mode == Mode::RecoveryOnly && path == "resume" {
            return replay(sql, grant, op, r);
        }
        return Ok(Response::json(200, &r));
    }
    let header = operation::load(sql, grant, op)?;
    if matches!(
        header.get("phase").and_then(Json::as_str),
        Some("aborting" | "releasing" | "released")
    ) {
        return Err(conflict("aborting"));
    }
    let (ck, manifest) = checkpoint::load(sql, op)?;
    let hash = checkpoint::id(&manifest)?;
    if body["manifest"] != hash {
        return Err(conflict("manifest_mismatch"));
    }
    verify::proven(sql, op, &hash)?;
    let local = manifest.get("delta_root").is_some_and(Json::is_null);
    if (local && path == "decide") || (!local && path == "swap") {
        return Err(conflict("wrong_authority"));
    }
    if local {
        owners.check_epoch(&ck)?;
        return install::local(sql, grant, &ck, &manifest, header);
    }
    sql.exec("CREATE TABLE IF NOT EXISTS v2_installs(operation TEXT PRIMARY KEY NOT NULL,sequence INTEGER NOT NULL,ack BLOB NOT NULL)",&[])?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_published_members(operation TEXT NOT NULL,resource TEXT NOT NULL,delta BLOB NOT NULL,PRIMARY KEY(operation,resource))",&[])?;
    Ok(forward(grant, op, None, Step::Choose { manifest, resume: path == "resume" }))
}

pub(super) fn participant(
    sql: &impl Sql,
    grant: &Grant,
    op: &str,
    stage: bool,
    step: &Step,
) -> Result<Response> {
    match (stage, step) {
        (false, Step::Choose { manifest, resume }) => {
            gate::choose(sql, grant, op, manifest, *resume)
        }
        (true, Step::Install(_) | Step::Publish { .. } | Step::Finish(_)) => {
            install::handle(sql, grant, op, step)
        }
        (false, Step::Begin(_) | Step::Expand(_) | Step::Batch(_) | Step::Flip(_)) => {
            transfer::transfer(sql, grant, op, step)
        }
        (true, Step::Fetch(cursor)) => transfer::fetch(sql, grant, op, cursor),
        (false, Step::Reopen(ack)) => gate::open(sql, grant, op, ack),
        _ => Err(bad_request()),
    }
}

pub(super) fn route(req: &Request) -> Option<(&str, &str)> {
    let (stage, op) = req.path.strip_prefix("/v2/stages/")?.split_once("/operations/")?;
    (req.method == crate::http::Method::Get
        && work::valid(stage)
        && work::valid(op)
        && req.query.is_empty()
        && req.body.is_empty())
    .then_some((stage, op))
}

pub(super) fn status(sql: &impl Sql, stage: &str, op: &str) -> Result<Response> {
    let binding = resolve_current(sql, stage, None)?.binding;
    Ok(send(
        Some(&binding.locator),
        Action::Result { stage: stage.into(), store: binding.store, operation: op.into() },
    ))
}

pub(super) fn report(
    sql: &impl Sql,
    locator: &str,
    stage: &str,
    store: &str,
    op: &str,
) -> Result<Response> {
    storage::stage(sql, locator, stage, store)?;
    if let Some(receipt) = result(sql, op)? {
        return Ok(match receipt {
            Receipt::Publication { .. } => {
                Response::json(200, &json!({"phase":"completed","receipt":receipt}))
            }
            Receipt::Abort { .. } => Response::json(200, &receipt),
        });
    }
    Err(refuse(404, "not_found"))
}
