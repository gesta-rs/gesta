use super::claim::existing;
use super::{
    Action, Grant, Result, Rpc, bad_request, capacity, conflict, current, operation, refuse, send,
    storage,
};
use crate::http::{LEASE_HEADER, Method, REQUEST_HEADER, Request, Response};
use crate::sql::{Sql, SqlError, Value};
use crate::v2::objects::digest;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use std::borrow::Cow;

pub(in crate::v2) const CHECK: &str = "/internal/check-writer";

fn recovery(path: &str) -> Option<(&str, &str)> {
    let (op, suffix) = path.strip_prefix("operations/")?.split_once("/recover/")?;
    valid(op).then_some((op, suffix))
}

pub(crate) fn route(req: &Request) -> Option<(&str, &str)> {
    let (stage, path) = req.path.strip_prefix("/v2/stages/")?.split_once('/')?;
    (req.method == Method::Post
        && (recovery(path).is_some()
            || matches!(
                path,
                "open"
                    | "abort"
                    | "abort/release"
                    | "abort/finish"
                    | "dirty"
                    | "journal"
                    | "journal/start"
                    | "journal/admit"
                    | "resolve-dispatch"
                    | "resolve-release"
                    | "obligations"
                    | "checkpoint"
                    | "prepare"
                    | "verify"
                    | "resume"
                    | "decide"
                    | "swap"
                    | "capacity/begin-release"
                    | "capacity/release"
                    | "staging"
                    | "capacity/begin"
                    | "capacity/reserve"
                    | "capacity/resume"
                    | "freeze-plan"
                    | "admit-bounds"
                    | "owners/reserve"
            )))
    .then_some((stage, path))
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Work {
    path: String,
    request: String,
    fingerprint: String,
    body: Json,
    owners: existing::Owners,
}

/// The registry sees the grant and opaque owner lookups, never a stage's
/// typed paths, plan, or uploaded private records.
pub struct Routed<'a> {
    pub request: Cow<'a, Request>,
    work: Option<Work>,
}

impl Routed<'_> {
    /// Attach the original arguments only after the registry selects the locator.
    pub fn forward(self, reply: Response) -> Response {
        let Some(mut work) = self.work else { return reply };
        if reply.status != 202 {
            return reply;
        }
        let Ok(Rpc { locator: Some(locator), action: Action::Checked { resume_only, owners } }) =
            crate::v2::continuation(&reply)
        else {
            return crate::v2::unavailable();
        };
        if resume_only && !matches!(work.path.as_str(), "resume" | "abort" | "abort/finish") {
            return Response::json(409, &serde_json::json!({"error":"grant_mismatch"}));
        }
        work.owners = owners;
        send(Some(&locator), Action::Work(work))
    }
}

fn unique<'a>(req: &'a Request, key: &str) -> Option<&'a str> {
    let mut headers = req.headers.iter().filter(|(k, _)| k.eq_ignore_ascii_case(key));
    let value = &headers.next()?.1;
    headers.next().is_none().then_some(value)
}

pub(super) fn valid(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| matches!(b,b'0'..=b'9'|b'a'..=b'f'))
}

fn parts<'a>(path: &'a str, body: &'a Json) -> Result<(Grant, &'a str)> {
    let raw = body.get("grant").ok_or_else(bad_request)?;
    let grant = Grant::deserialize(raw).map_err(|_| bad_request())?;
    if &serde_json::json!(grant) != raw {
        return Err(bad_request());
    }
    if let Some((op, _)) = recovery(path) {
        if grant.operation.as_deref().is_some_and(|id| id != op) {
            return Err(conflict("wrong_operation"));
        }
        return Ok((grant, op));
    }
    let source =
        if path == "prepare" { body.get("manifest").ok_or_else(bad_request)? } else { body };
    let op = source
        .get("operation")
        .and_then(Json::as_str)
        .filter(|id| valid(id))
        .ok_or_else(bad_request)?;
    if grant.operation.as_deref().is_some_and(|id| id != op) {
        return Err(conflict(if matches!(path, "resume" | "checkpoint") {
            "wrong_operation"
        } else {
            "recovery_only"
        }));
    }
    Ok((grant, op))
}

fn prepare(req: &Request) -> Result<Routed<'_>> {
    let Some((stage, path)) = route(req) else {
        return Ok(Routed { request: Cow::Borrowed(req), work: None });
    };
    let request = unique(req, REQUEST_HEADER).filter(|id| valid(id)).ok_or_else(bad_request)?;
    if !valid(stage) || (!req.query.is_empty() && !matches!(recovery(path), Some((_, "journal")))) {
        return Err(bad_request());
    }
    let limit = if matches!(path, "staging" | "journal" | "journal/start") {
        (crate::MAX_VALUE_BYTES * 8).div_ceil(6) + 4096
    } else {
        65536
    };
    if req.body.len() > limit {
        return Err(refuse(413, "too_large"));
    }
    let mut body: Json = serde_json::from_slice(&req.body).map_err(|_| bad_request())?;
    let mut canonical = serde_json::to_vec(&body).map_err(|_| bad_request())?;
    if canonical != req.body {
        return Err(bad_request());
    }
    let (grant, _) = parts(path, &body)?;
    if grant.fence.stage != stage {
        return Err(conflict("grant_mismatch"));
    }
    if unique(req, LEASE_HEADER) != Some(grant.token.to_string().as_str()) {
        return Err(refuse(400, "lease_mismatch"));
    }
    let mut gate = Request::new(Method::Post, CHECK).json(&grant);
    if recovery(path).is_some() {
        gate = gate.header("gesta-recovery", "1");
    }
    match path {
        "journal" | "journal/start" | "journal/admit" | "owners/reserve"
            if path == "journal/admit"
                || body.get("outcome").and_then(Json::as_str) == Some("pending")
                || (path == "owners/reserve" && body.get("expected").is_some()) =>
        {
            let id = body
                .get("resource")
                .and_then(Json::as_str)
                .filter(|id| valid(id))
                .ok_or_else(bad_request)?;
            gate = gate.query("owner", id);
        }
        "dirty" => {
            let members = body
                .get("members")
                .and_then(Json::as_array)
                .filter(|a| a.len() <= 256)
                .ok_or_else(bad_request)?;
            for member in members {
                let id = member.as_str().filter(|id| valid(id)).ok_or_else(bad_request)?;
                gate = gate.query("owner", id);
            }
        }
        "swap" | "resume" => gate = gate.query("publication", "1"),
        _ => (),
    }
    let mut path = path.to_owned();
    if !req.query.is_empty() {
        let target = req.target();
        if target.len() > 1024 {
            return Err(bad_request());
        }
        path.push_str(target.strip_prefix(&req.path).ok_or_else(bad_request)?);
    }
    // Authenticate the grant on both authorities, but identify a retry by its
    // arguments. Renewal changes the expiry, not the work being requested.
    let fingerprint = if recovery(&path).is_some() {
        String::new()
    } else {
        let credential = body.get_mut("grant").ok_or_else(bad_request)?.take();
        canonical.clear();
        serde_json::to_writer(&mut canonical, &body).map_err(|_| bad_request())?;
        *body.get_mut("grant").ok_or_else(bad_request)? = credential;
        digest(&canonical)
    };
    let work = Work {
        path,
        request: request.into(),
        fingerprint,
        body,
        owners: existing::Owners::default(),
    };
    Ok(Routed { request: Cow::Owned(gate), work: Some(work) })
}

/// Call after authentication, before sending a request to the registry.
pub fn routed(req: &Request) -> Result<Routed<'_>, Response> {
    prepare(req).map_err(|error| error.into_response().unwrap_or_else(|_| crate::v2::unavailable()))
}

pub(super) fn check(sql: &impl Sql, req: &Request, now: u64) -> Result<Response> {
    let grant: Grant = serde_json::from_slice(&req.body).map_err(|_| bad_request())?;
    storage::registry(sql)?;
    let resolved = current(sql, &grant.fence)?;
    let lease = storage::required(sql, &grant.fence.stage)?;
    let resume_only = lease.resuming(&grant);
    if resume_only {
        super::live(grant.fence.expires_ms, now)?;
    } else if req.header_value("gesta-recovery").is_some() {
        lease.check_deadline(&grant, now, "lease_expired")?;
    } else {
        lease.check(&grant, now)?;
    }
    let owners = existing::sample(sql, &grant, &req.query)?;
    Ok(send(Some(&resolved.binding.locator), Action::Checked { resume_only, owners }))
}

pub(super) fn stage(sql: &impl Sql, locator: &str, work: &Work, now: u64) -> Result<Response> {
    let (grant, operation) = parts(&work.path, &work.body)?;
    let stage = &grant.fence.stage;
    storage::stage(sql, locator, stage, &grant.fence.store)?;
    let lease = storage::required(sql, stage)?;
    if let Some((op, suffix)) = recovery(&work.path) {
        lease.check_deadline(&grant, now, "lease_expired")?;
        return super::recovery::read(sql, &grant, op, suffix, &work.body);
    }
    if matches!(work.path.as_str(), "resume" | "abort" | "abort/finish") && lease.resuming(&grant) {
        super::live(grant.fence.expires_ms, now)?;
    } else {
        lease.check(&grant, now)?;
    }
    super::reclaim::maintain(sql, stage, now, 8)?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_work_requests (request TEXT PRIMARY KEY NOT NULL, operation TEXT NOT NULL, path TEXT NOT NULL, fingerprint TEXT NOT NULL, response BLOB)",&[])?;
    let request = Value::text(&work.request);
    let prior = sql
        .query(
            "SELECT path,fingerprint,response FROM v2_work_requests WHERE request=?1",
            std::slice::from_ref(&request),
        )?
        .pop();
    let fresh = prior.is_none();
    if matches!(
        work.path.as_str(),
        "dirty"
            | "journal"
            | "journal/start"
            | "journal/admit"
            | "owners/reserve"
            | "obligations"
            | "checkpoint"
            | "abort"
            | "prepare"
            | "swap"
            | "decide"
            | "resume"
    ) {
        super::resolution::ready(sql, operation)?;
    }
    if let Some(row) = prior {
        let [Value::Text(path), Value::Text(fingerprint), response] =
            <[Value; 3]>::try_from(row).map_err(|_| SqlError("invalid request receipt".into()))?
        else {
            return Err(SqlError("invalid request receipt".into()).into());
        };
        if path != work.path || fingerprint != work.fingerprint {
            return Err(conflict("request_conflict"));
        }
        if let Value::Blob(body) = response
            && !matches!(work.path.as_str(), "abort" | "journal/start" | "journal/admit")
            && !(work.path == "owners/reserve" && work.body.get("expected").is_some())
        {
            return Ok(Response { status: 200, content_type: "application/json".into(), body });
        }
    }
    let reply = match work.path.as_str() {
        "open" => operation::open(sql, &grant, &work.body)?,
        path @ ("abort" | "abort/finish") => super::abort::handle(sql, &grant, path, &work.body)?,
        path @ ("resume" | "decide" | "swap") => {
            super::publication::handle(sql, &grant, path, &work.body, &work.owners)?
        }
        path @ ("capacity/begin-release" | "capacity/release" | "abort/release") => {
            capacity::release::begin(sql, &grant, path, &work.body)?
        }
        "resolve-dispatch" => super::resolution::resolve(sql, &grant, &work.body)?,
        "resolve-release" => super::resolution::release(sql, &grant, &work.body)?,
        "checkpoint" => super::checkpoint::freeze(sql, &grant, &work.body)?,
        "prepare" => super::checkpoint::prepare(sql, &grant, &work.body)?,
        "verify" => super::verify::advance(sql, &grant, &work.body)?,
        "dirty" => super::dirty::mark(sql, &grant, &work.body, &work.owners)?,
        "journal/admit" => super::journal::admit(sql, &grant, &work.body, &work.owners)?,
        "journal" | "journal/start" => super::journal::record(
            sql,
            &grant,
            &work.body,
            &work.owners,
            work.path == "journal/start",
        )?,
        "obligations" => super::obligations::replace(sql, &grant, &work.body, fresh)?,
        "staging" => operation::staging(sql, &grant, &work.body)?,
        "owners/reserve" if work.body.get("expected").is_some() => {
            super::claim::copy::reserve(sql, &grant, &work.body, &work.owners)?
        }
        "owners/reserve" => super::claim::reserve(sql, &grant, &work.body)?,
        path => capacity::handle(sql, &grant, path, &work.body)?,
    };
    if fresh && matches!(reply.status, 200 | 202) {
        let saved = if reply.status == 200 { Value::Blob(reply.body.clone()) } else { Value::Null };
        sql.exec("INSERT INTO v2_work_requests(request,operation,path,fingerprint,response) VALUES (?1,?2,?3,?4,?5)",&[request,Value::text(operation),Value::text(&work.path),Value::text(&work.fingerprint),saved])?;
    }
    Ok(reply)
}
