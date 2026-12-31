//! Read pinned operation roots and their stage-local projections. A published
//! checkpoint keeps its remaining obligations reachable after capacity release.

mod page;

use super::*;
use crate::sql::Value;
use crate::v2::objects::{Objects, digest};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::Value as Json;

fn corrupt() -> SqlError {
    SqlError("invalid recovery index".into())
}

pub(super) fn predecessor(sql: &impl Sql, header: &Json) -> Result<Json> {
    let stage = header["stage"].as_str().ok_or_else(corrupt)?;
    let id = header["predecessor_head"].as_str().ok_or_else(corrupt)?;
    // Stage initialization pins the canonical empty head without uploading an object.
    let empty = storage::empty_head(stage);
    if digest(&serde_json::to_vec(&empty).map_err(|_| corrupt())?) == id {
        return Ok(empty);
    }
    let bytes = Objects::open(sql, stage)?.get("head", id)?;
    Ok(serde_json::from_slice(&bytes).map_err(|_| corrupt())?)
}

fn fields(body: &Json, names: &[&str]) -> Result<()> {
    let object = body.as_object().ok_or_else(bad_request)?;
    if object.keys().any(|name| name != "grant" && !names.contains(&name.as_str())) {
        return Err(refuse(400, "unknown_field"));
    }
    if names.iter().any(|name| !object.contains_key(*name)) {
        return Err(bad_request());
    }
    Ok(())
}

pub(super) fn valid(id: &str, len: usize) -> bool {
    id.len() == len && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn id(value: &Json) -> Result<&str> {
    value.as_str().filter(|s| valid(s, 32)).ok_or_else(bad_request)
}

fn root<'a>(header: &Json, body: &'a Json, role: &str) -> Result<&'a str> {
    let root = body["root"].as_str().filter(|s| valid(s, 64)).ok_or_else(bad_request)?;
    if header[role] == root {
        return Ok(root);
    }
    Err(unreachable_root(header, root))
}

fn unreachable_root(header: &Json, root: &str) -> Failure {
    let other = [
        "plan_root",
        "journal_root",
        "obligations_root",
        "resolution_root",
        "predecessor_head",
        "checkpoint",
    ];
    if other.iter().any(|key| header[*key] == root)
        || header.pointer("/dirty/root").and_then(Json::as_str) == Some(root)
    {
        return conflict("wrong_kind");
    }
    conflict("not_reachable")
}

fn record(
    sql: &impl Sql,
    stage: &str,
    kind: &str,
    entry: &Json,
    slot: &Json,
    admitted: Option<bool>,
) -> Result<Response> {
    let version = slot["version"].as_str().ok_or_else(corrupt)?;
    let bytes = Objects::open(sql, stage)?.get(kind, version)?;
    if slot["length"].as_u64() != Some(bytes.len() as u64) {
        return Err(corrupt().into());
    }
    #[derive(Serialize)]
    struct Record<'a> {
        entry: &'a Json,
        record: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        admitted: Option<bool>,
    }
    Ok(Response::json(200, &Record { entry, record: URL_SAFE_NO_PAD.encode(bytes), admitted }))
}

fn trusted(
    sql: &impl Sql,
    header: &Json,
    resource: &str,
    dispatch: &str,
    include_admission: bool,
) -> Result<Response> {
    if !valid(resource, 32) || !valid(dispatch, 32) {
        return Err(bad_request());
    }
    let operation = header["operation"].as_str().ok_or_else(corrupt)?;
    let stage = header["stage"].as_str().ok_or_else(corrupt)?;
    let entry = journal::load(sql, operation, dispatch)?
        .filter(|entry| entry.get("resource").and_then(Json::as_str) == Some(resource))
        .ok_or_else(|| conflict("not_reachable"))?;
    if entry.get("operation").and_then(Json::as_str) != Some(operation)
        || entry.get("stage").and_then(Json::as_str) != Some(stage)
        || entry.get("dispatch").and_then(Json::as_str) != Some(dispatch)
    {
        return Err(corrupt().into());
    }
    // Admission does not change the sealed frame or its index root. Read the
    // permit in the same transaction, and only for clients requesting it.
    let admitted = if include_admission {
        let rows = sql.query(
            "SELECT started FROM v2_journal WHERE operation=?1 AND dispatch=?2",
            &[Value::text(operation), Value::text(dispatch)],
        )?;
        match rows.first().and_then(|r| r.first()).and_then(Value::as_u64) {
            Some(0) => Some(false),
            Some(1) => Some(true),
            _ => return Err(corrupt().into()),
        }
    } else {
        None
    };
    record(sql, stage, "journal", &entry, &entry, admitted)
}

pub(super) fn read(
    sql: &impl Sql,
    grant: &Grant,
    operation: &str,
    suffix: &str,
    body: &Json,
) -> Result<Response> {
    let stage = &grant.fence.stage;
    if suffix == "obligations" {
        fields(body, &["after", "limit", "root"])?;
        let pinned = match publication::result(sql, operation)? {
            Some(Receipt::Publication { manifest, .. }) => {
                if let Some(audit) = reclaim::audit(sql, operation)? {
                    if audit.get("stage").and_then(Json::as_str) != Some(stage.as_str())
                        || audit.get("operation").and_then(Json::as_str) != Some(operation)
                        || audit.get("manifest").and_then(Json::as_str) != Some(manifest.as_str())
                    {
                        return Err(corrupt().into());
                    }
                    root(&audit, body, "obligations_root")?;
                    return page::obligations(sql, operation, body);
                }
                let (ck, prepared) = checkpoint::load(sql, operation)?;
                if prepared.get("stage").and_then(Json::as_str) != Some(stage.as_str())
                    || prepared.get("operation").and_then(Json::as_str) != Some(operation)
                    || checkpoint::id(&prepared)? != manifest
                    || prepared.get("checkpoint").and_then(Json::as_str)
                        != Some(checkpoint::id(&ck)?.as_str())
                {
                    return Err(corrupt().into());
                }
                ck
            }
            _ => operation::load(sql, grant, operation)?,
        };
        root(&pinned, body, "obligations_root")?;
        return page::obligations(sql, operation, body);
    }
    let header = operation::load(sql, grant, operation)?;
    match suffix {
        "header" => {
            fields(body, &[])?;
            Ok(Response::json(200, &header))
        }
        "roots" => {
            fields(body, &[])?;
            let head = predecessor(sql, &header)?;
            Ok(Response::json(
                200,
                &json!({
                    "predecessor":header.get("predecessor_head").ok_or_else(corrupt)?, "evidence_root":head.pointer("/roots/evidence").ok_or_else(corrupt)?
                }),
            ))
        }
        "prepared" => {
            fields(body, &["checkpoint"])?;
            let expected = body
                .get("checkpoint")
                .and_then(Json::as_str)
                .filter(|id| valid(id, 64))
                .ok_or_else(bad_request)?;
            if header.get("checkpoint").and_then(Json::as_str) != Some(expected) {
                return Err(conflict("not_reachable"));
            }
            let (ck, manifest) = checkpoint::read(sql, operation)?;
            if checkpoint::id(&ck)? != expected
                || manifest
                    .as_ref()
                    .is_some_and(|m| m.get("checkpoint") != header.get("checkpoint"))
            {
                return Err(corrupt().into());
            }
            let id = manifest.as_ref().map(checkpoint::id).transpose()?;
            Ok(Response::json(200, &json!({"checkpoint":expected,"manifest":id})))
        }
        "publication" => {
            fields(body, &["manifest"])?;
            let (ck, manifest) = checkpoint::load(sql, operation)?;
            if body["manifest"] != checkpoint::id(&manifest)?
                || header.get("checkpoint") != manifest.get("checkpoint")
            {
                return Err(conflict("not_reachable"));
            }
            let cursor = verify::progress(sql, operation)?;
            Ok(Response::json(200, &json!({"checkpoint":ck,"manifest":manifest,"cursor":cursor})))
        }
        "evidence-index" => {
            fields(body, &["after", "limit", "root"])?;
            let prior = predecessor(sql, &header)?;
            let root = root(prior.get("roots").ok_or_else(corrupt)?, body, "evidence")?;
            page::evidence_index(sql, stage, root, body)
        }
        "evidence" => {
            fields(body, &["root", "evidence"])?;
            let evidence = id(&body["evidence"])?;
            let root = &body["root"];
            if !root.as_str().is_some_and(|s| valid(s, 64)) {
                return Err(bad_request());
            }
            let prior = predecessor(sql, &header)?;
            if prior.pointer("/roots/evidence") != Some(root)
                && (header.get("checkpoint").is_none_or(Json::is_null)
                    || checkpoint::read(sql, operation)?.0.get("evidence_root") != Some(root))
            {
                return Err(unreachable_root(&header, root.as_str().ok_or_else(bad_request)?));
            }
            let entry =
                checkpoint::lookup(&Objects::open(sql, stage)?, "evidence_index", root, evidence)?
                    .ok_or_else(|| conflict("not_reachable"))?;
            record(sql, stage, "evidence", &entry, entry.get("value").ok_or_else(corrupt)?, None)
        }
        "resolutions" => {
            fields(body, &["after", "limit", "root"])?;
            if header.get("resolution_root") != body.get("root") {
                return Err(conflict("stale_cursor"));
            }
            page::resolutions(sql, operation, body)
        }
        "plan" => {
            fields(body, &["after", "limit", "root"])?;
            root(&header, body, "plan_root")?;
            page::plan(sql, stage, operation, body)
        }
        "intent" => {
            fields(body, &["dispatch", "root"])?;
            root(&header, body, "plan_root")?;
            let entry = page::dispatch(sql, stage, operation, id(&body["dispatch"])?)?;
            record(
                sql,
                stage,
                "approved_intent",
                &entry,
                entry.pointer("/value/intent").ok_or_else(corrupt)?,
                None,
            )
        }
        "journal" if body.get("resource").is_some() || body.get("dispatch").is_some() => {
            fields(body, &["resource", "dispatch", "root"])?;
            root(&header, body, "journal_root")?;
            trusted(
                sql,
                &header,
                body["resource"].as_str().ok_or_else(bad_request)?,
                body["dispatch"].as_str().ok_or_else(bad_request)?,
                false,
            )
        }
        _ if suffix.starts_with("journal/") => {
            let include_admission = body.get("include_admission") == Some(&Json::Bool(true));
            if include_admission {
                fields(body, &["root", "include_admission"])?;
            } else {
                fields(body, &["root"])?;
            }
            root(&header, body, "journal_root")?;
            let (resource, dispatch) = suffix
                .strip_prefix("journal/")
                .and_then(|s| s.split_once('/'))
                .ok_or_else(bad_request)?;
            trusted(sql, &header, resource, dispatch, include_admission)
        }
        _ if suffix == "journal" || suffix.starts_with("journal?") => {
            fields(body, &["root"])?;
            let root = root(&header, body, "journal_root")?;
            page::journal(sql, operation, root, suffix.strip_prefix("journal?"))
        }
        _ => Err(bad_request()),
    }
}
