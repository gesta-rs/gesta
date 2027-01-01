mod list;
mod mutation;

use crate::http::{Method, Request, Response};
use crate::sql::{Row, Sql, SqlError, Value};
use crate::valid_name;
use serde::Serialize;
use serde_json::json;

const MAX_COUNTER: u64 = 9_007_199_254_740_991;

pub(crate) enum Failure {
    Sql(SqlError),
    Refused(Response),
}

impl From<SqlError> for Failure {
    fn from(error: SqlError) -> Self {
        Self::Sql(error)
    }
}

impl Failure {
    pub(crate) fn into_response(self) -> Result<Response, SqlError> {
        match self {
            Self::Sql(error) => Err(error),
            Self::Refused(response) => Ok(response),
        }
    }
}

fn refuse(status: u16, code: &str) -> Failure {
    Failure::Refused(Response::json(status, &json!({"error": code})))
}

fn conflict(code: &str) -> Failure {
    refuse(409, code)
}

fn bad_request() -> Failure {
    refuse(400, "bad_request")
}

fn corrupt() -> SqlError {
    SqlError("invalid registry row".into())
}

fn valid_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn address(text: &str) -> Option<(&str, &str, &str)> {
    let (project, rest) = text.split_once('/')?;
    let (stack, stage) = rest.split_once('/')?;
    (valid_name(project) && valid_name(stack) && valid_name(stage))
        .then_some((project, stack, stage))
}

#[derive(Serialize)]
struct Metadata {
    default_project: String,
    membership_generation: u64,
    store: String,
}

#[derive(Serialize)]
pub(crate) struct Binding {
    pub address: String,
    pub binding_generation: u64,
    pub locator: String,
    pub project: String,
    pub registered_at: u64,
    pub stack: String,
    pub stage: String,
    pub store: String,
}

#[derive(Serialize)]
pub(crate) struct Resolved {
    pub binding: Binding,
    pub membership_generation: u64,
}

// Discovery must not create tables. A v1 index requires an explicit upgrade, even if empty.
fn discover(sql: &impl Sql) -> Result<Option<Metadata>, Failure> {
    let tables = sql.query(
        "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('state_index','v2_registry')",
        &[],
    )?;
    if tables.is_empty() {
        return Ok(None);
    }
    if tables.iter().any(|row| row.first().and_then(Value::as_str) == Some("state_index")) {
        return Err(conflict("upgrade_required"));
    }
    let row = sql
        .query("SELECT default_project, membership_generation, store FROM v2_registry", &[])?
        .pop()
        .ok_or_else(corrupt)?;
    let [Value::Text(default_project), generation, Value::Text(store)] =
        <[Value; 3]>::try_from(row).map_err(|_| corrupt())?
    else {
        return Err(corrupt().into());
    };
    Ok(Some(Metadata {
        default_project,
        membership_generation: generation.as_u64().ok_or_else(corrupt)?,
        store,
    }))
}

fn metadata(sql: &impl Sql) -> Result<Metadata, Failure> {
    discover(sql)?.ok_or_else(|| conflict("uninitialized"))
}

fn binding(row: Row, store: &str) -> Result<Binding, SqlError> {
    let mut columns = row.into_iter();
    let mut text = || columns.next().and_then(Value::into_text).ok_or_else(corrupt);
    Ok(Binding {
        address: text()?,
        project: text()?,
        stack: text()?,
        stage: text()?,
        locator: text()?,
        registered_at: columns.next().and_then(|v| v.as_u64()).ok_or_else(corrupt)?,
        binding_generation: columns.next().and_then(|v| v.as_u64()).ok_or_else(corrupt)?,
        store: store.to_owned(),
    })
}

/// Read the live binding in the writer's transaction, never a registration receipt.
pub(crate) fn resolve_current(
    sql: &impl Sql,
    stage: &str,
    expected: Option<u64>,
) -> Result<Resolved, Failure> {
    if !valid_id(stage) {
        return Err(bad_request());
    }
    let meta = metadata(sql)?;
    if expected.is_some_and(|generation| generation != meta.membership_generation) {
        return Err(conflict("stale_membership"));
    }
    let mut row = sql
        .query(
            "SELECT address, project, stack, stage, locator, registered_at, binding_generation,
                    retired FROM v2_bindings WHERE stage=?1",
            &[Value::text(stage)],
        )?
        .pop()
        .ok_or_else(|| conflict("unknown_stage"))?;
    if row.pop().and_then(|v| v.as_u64()).ok_or_else(corrupt)? != 0 {
        return Err(conflict("stale_binding"));
    }
    Ok(Resolved {
        binding: binding(row, &meta.store)?,
        membership_generation: meta.membership_generation,
    })
}

fn by_address(sql: &impl Sql, meta: &Metadata, name: &str) -> Result<Option<Binding>, Failure> {
    let Some(mut row) = sql
        .query(
            "SELECT address, project, stack, stage, locator, registered_at, binding_generation,
                    retired FROM v2_bindings WHERE address=?1",
            &[Value::text(name)],
        )?
        .pop()
    else {
        return Ok(None);
    };
    if row.pop().and_then(|v| v.as_u64()).ok_or_else(corrupt)? != 0 {
        return Err(conflict("retired"));
    }
    Ok(Some(binding(row, &meta.store)?))
}

fn stack_id(sql: &impl Sql, project: &str, stack_name: &str) -> Result<Option<String>, SqlError> {
    sql.query(
        "SELECT stack FROM v2_stacks WHERE project=?1 AND name=?2",
        &[Value::text(project), Value::text(stack_name)],
    )?
    .pop()
    .map(|mut row| row.pop().and_then(Value::into_text).ok_or_else(corrupt))
    .transpose()
}

fn lookup(sql: &impl Sql, req: &Request) -> Result<Response, Failure> {
    let name = req.query_value("address").ok_or_else(bad_request)?;
    let (project_name, stack_name, _) = address(name).ok_or_else(bad_request)?;
    let meta = metadata(sql)?;
    let project = sql
        .query("SELECT project FROM v2_projects WHERE name=?1", &[Value::text(project_name)])?
        .pop()
        .map(|mut row| row.pop().and_then(Value::into_text).ok_or_else(corrupt))
        .transpose()?;
    let stack = match project.as_deref() {
        Some(id) => stack_id(sql, id, stack_name)?,
        None => None,
    };
    let current = by_address(sql, &meta, name)?;
    Ok(Response::json(
        200,
        &json!({
            "binding": current, "metadata": meta, "project": project, "stack": stack,
        }),
    ))
}

pub(super) fn handle(sql: &impl Sql, req: &Request, now_ms: u64) -> Result<Response, Failure> {
    let path = req.path.as_str();
    if req.method == Method::Get && !req.body.is_empty() {
        return Err(bad_request());
    }
    let allowed: &[&str] = match path {
        "/v2/stages" => &["filter", "limit", "cursor"],
        "/v2/lookup" => &["address"],
        _ => &[],
    };
    if req.query.len() > allowed.len()
        || req.query.iter().enumerate().any(|(i, (key, _))| {
            !allowed.contains(&key.as_str()) || req.query.iter().take(i).any(|(k, _)| k == key)
        })
    {
        return Err(bad_request());
    }
    match (req.method, path) {
        (Method::Post, "/v2/initialize" | "/v2/projects" | "/v2/register") => {
            mutation::run(sql, req, now_ms)
        }
        (Method::Get, "/v2/identity") => Ok(Response::json(200, &metadata(sql)?)),
        (Method::Get, "/v2/lookup") => lookup(sql, req),
        (Method::Get, "/v2/stages") => list::page(sql, req),
        (Method::Get, path) => {
            let stage = path
                .strip_prefix("/v2/stages/")
                .filter(|s| !s.contains('/'))
                .ok_or_else(|| refuse(404, "not_found"))?;
            Ok(Response::json(200, &resolve_current(sql, stage, None)?))
        }
        _ => Err(refuse(404, "not_found")),
    }
}
