use super::{
    Binding, Failure, MAX_COUNTER, Metadata, bad_request, by_address, conflict, corrupt, discover,
    refuse, stack_id, valid_id,
};
use crate::http::{REQUEST_HEADER, Request, Response};
use crate::sql::{Sql, Value};
use crate::valid_name;
use serde::{Deserialize, Serialize};
use serde_json::json;

// IDs are unique across kinds and remain reserved when a binding is retired.
const SCHEMA: &[&str] = &[
    "CREATE TABLE v2_registry (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1), store TEXT NOT NULL,
        default_project TEXT NOT NULL, membership_generation INTEGER NOT NULL
    )",
    "CREATE TABLE v2_ids (id TEXT PRIMARY KEY NOT NULL)",
    "CREATE TABLE v2_projects (
        project TEXT PRIMARY KEY NOT NULL, name TEXT UNIQUE NOT NULL,
        membership_generation INTEGER NOT NULL
    )",
    "CREATE TABLE v2_stacks (
        stack TEXT PRIMARY KEY NOT NULL, project TEXT NOT NULL, name TEXT NOT NULL,
        UNIQUE(project, name)
    )",
    "CREATE TABLE v2_bindings (
        stage TEXT PRIMARY KEY NOT NULL, stack TEXT NOT NULL, project TEXT NOT NULL,
        project_name TEXT NOT NULL, stack_name TEXT NOT NULL, stage_name TEXT NOT NULL,
        address TEXT GENERATED ALWAYS AS (project_name || '/' || stack_name || '/' || stage_name)
            VIRTUAL UNIQUE,
        locator TEXT UNIQUE NOT NULL, registered_at INTEGER NOT NULL,
        binding_generation INTEGER NOT NULL, retired INTEGER NOT NULL DEFAULT 0,
        UNIQUE(stack, stage_name)
    )",
    "CREATE INDEX v2_live_addresses ON v2_bindings(project_name, stack_name, stage_name)
        WHERE retired=0",
    "CREATE TABLE v2_receipts (
        request TEXT PRIMARY KEY NOT NULL, kind TEXT NOT NULL,
        arguments BLOB NOT NULL, response BLOB NOT NULL
    )",
];

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Initialize<'a> {
    default_project: &'a str,
    store: &'a str,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Project<'a> {
    expected_membership_generation: u64,
    name: &'a str,
    project: &'a str,
    store: &'a str,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Register<'a> {
    expected_membership_generation: u64,
    project: &'a str,
    stack: &'a str,
    stack_name: &'a str,
    stage: &'a str,
    stage_name: &'a str,
    store: &'a str,
}

fn parse<'a, T: Deserialize<'a> + Serialize>(req: &'a Request) -> Result<T, Failure> {
    let args: T = serde_json::from_slice(&req.body).map_err(|_| bad_request())?;
    if serde_json::to_vec(&args).map_err(|_| bad_request())? != req.body {
        return Err(bad_request());
    }
    Ok(args)
}

pub(super) fn run(sql: &impl Sql, req: &Request, now_ms: u64) -> Result<Response, Failure> {
    let mut ids = req.headers.iter().filter(|(name, _)| name.eq_ignore_ascii_case(REQUEST_HEADER));
    let (_, id) = ids.next().ok_or_else(bad_request)?;
    if ids.next().is_some() || !valid_id(id) || req.body.len() > 1024 {
        return Err(bad_request());
    }
    let kind = match req.path.as_str() {
        "/v2/initialize" => "initialize",
        "/v2/projects" => "create_project",
        "/v2/register" => "register",
        _ => return Err(bad_request()),
    };
    let meta = discover(sql)?;
    let request = Value::text(id);
    // The header supplies the request key. The kind fixes the method and path; arguments
    // are the canonical body. A receipt survives subsequent changes to the named binding.
    if meta.is_some()
        && let Some(row) = sql
            .query(
                "SELECT kind, arguments, response FROM v2_receipts WHERE request=?1",
                std::slice::from_ref(&request),
            )?
            .pop()
    {
        let [Value::Text(saved), Value::Blob(args), Value::Blob(body)] =
            <[Value; 3]>::try_from(row).map_err(|_| corrupt())?
        else {
            return Err(corrupt().into());
        };
        if saved != kind || args != req.body {
            return Err(conflict("request_conflict"));
        }
        return Ok(Response { status: 200, content_type: "application/json".into(), body });
    }
    let response = match (kind, meta) {
        ("initialize", None) => initialize(sql, parse(req)?)?,
        ("initialize", Some(_)) => return Err(conflict("already_ready")),
        (_, None) => return Err(conflict("uninitialized")),
        ("create_project", Some(meta)) => create_project(sql, &meta, parse(req)?, now_ms)?,
        (_, Some(meta)) => register(sql, &meta, parse(req)?, now_ms)?,
    };
    sql.exec(
        "INSERT INTO v2_receipts(request, kind, arguments, response) VALUES (?1, ?2, ?3, ?4)",
        &[
            request,
            Value::text(kind),
            Value::Blob(req.body.clone()),
            Value::Blob(response.body.clone()),
        ],
    )?;
    Ok(response)
}

fn initialize(sql: &impl Sql, args: Initialize<'_>) -> Result<Response, Failure> {
    if !valid_id(args.store) || !valid_id(args.default_project) {
        return Err(bad_request());
    }
    if args.store == args.default_project {
        return Err(conflict("id_collision"));
    }
    for statement in SCHEMA {
        sql.exec(statement, &[])?;
    }
    let ids = [Value::text(args.store), Value::text(args.default_project)];
    sql.exec("INSERT INTO v2_ids(id) VALUES (?1), (?2)", &ids)?;
    sql.exec(
        "INSERT INTO v2_registry(singleton, store, default_project, membership_generation)
         VALUES (1, ?1, ?2, 1)",
        &ids,
    )?;
    sql.exec(
        "INSERT INTO v2_projects(project, name, membership_generation) VALUES (?1, 'default', 1)",
        &[Value::text(args.default_project)],
    )?;
    Ok(Response::json(
        200,
        &Metadata {
            default_project: args.default_project.into(),
            membership_generation: 1,
            store: args.store.into(),
        },
    ))
}

fn next(meta: &Metadata, store: &str, expected: u64) -> Result<u64, Failure> {
    if !valid_id(store) || expected > MAX_COUNTER {
        return Err(bad_request());
    }
    if meta.store != store {
        return Err(conflict("store_mismatch"));
    }
    if meta.membership_generation != expected {
        return Err(conflict("stale_membership"));
    }
    if expected == MAX_COUNTER {
        return Err(conflict("counter_exhausted"));
    }
    Ok(expected + 1)
}

fn check_unused(sql: &impl Sql, id: &str) -> Result<(), Failure> {
    if !sql.query("SELECT 1 FROM v2_ids WHERE id=?1", &[Value::text(id)])?.is_empty() {
        return Err(conflict("id_collision"));
    }
    Ok(())
}

// All refusals precede inserts. Any subsequent error must roll the whole transaction back.
fn advance(sql: &impl Sql, generation: u64) -> Result<(), Failure> {
    sql.exec("UPDATE v2_registry SET membership_generation=?1", &[Value::int(generation)])?;
    Ok(())
}

fn permit(sql: &impl Sql, now_ms: u64) -> Result<(), Failure> {
    if !crate::v2::writer::membership_available(sql, now_ms)? {
        return Err(conflict("lease_busy"));
    }
    Ok(())
}

fn create_project(
    sql: &impl Sql,
    meta: &Metadata,
    args: Project<'_>,
    now_ms: u64,
) -> Result<Response, Failure> {
    let generation = next(meta, args.store, args.expected_membership_generation)?;
    if !valid_id(args.project) {
        return Err(bad_request());
    }
    if !valid_name(args.name) {
        return Err(refuse(400, "invalid_name"));
    }
    let registered_at = if let Some(row) = sql
        .query(
            "SELECT project, membership_generation FROM v2_projects WHERE name=?1",
            &[Value::text(args.name)],
        )?
        .pop()
    {
        let [Value::Text(project), original] = row.as_slice() else {
            return Err(corrupt().into());
        };
        if project != args.project {
            return Err(conflict("already_registered"));
        }
        original.as_u64().ok_or_else(corrupt)?
    } else {
        check_unused(sql, args.project)?;
        permit(sql, now_ms)?;
        sql.exec("INSERT INTO v2_ids(id) VALUES (?1)", &[Value::text(args.project)])?;
        sql.exec(
            "INSERT INTO v2_projects(project, name, membership_generation) VALUES (?1, ?2, ?3)",
            &[Value::text(args.project), Value::text(args.name), Value::int(generation)],
        )?;
        advance(sql, generation)?;
        generation
    };
    Ok(Response::json(
        200,
        &json!({
            "membership_generation": registered_at, "name": args.name, "project": args.project,
        }),
    ))
}

fn register(
    sql: &impl Sql,
    meta: &Metadata,
    args: Register<'_>,
    now_ms: u64,
) -> Result<Response, Failure> {
    let generation = next(meta, args.store, args.expected_membership_generation)?;
    if ![args.project, args.stack, args.stage].into_iter().all(valid_id) {
        return Err(bad_request());
    }
    let project_name = sql
        .query("SELECT name FROM v2_projects WHERE project=?1", &[Value::text(args.project)])?
        .pop()
        .ok_or_else(|| conflict("missing_project"))?
        .pop()
        .and_then(Value::into_text)
        .ok_or_else(corrupt)?;
    if !valid_name(args.stack_name) || !valid_name(args.stage_name) {
        return Err(refuse(400, "invalid_name"));
    }
    let stack = stack_id(sql, args.project, args.stack_name)?;
    match stack.as_deref() {
        Some(id) if id != args.stack => return Err(conflict("stale_parent")),
        None => check_unused(sql, args.stack)?,
        _ => {}
    }
    let address = format!("{project_name}/{}/{}", args.stack_name, args.stage_name);
    if let Some(current) = by_address(sql, meta, &address)? {
        if current.stage != args.stage {
            return Err(conflict("already_registered"));
        }
        return Ok(Response::json(200, &current));
    }
    if args.stack == args.stage {
        return Err(conflict("id_collision"));
    }
    check_unused(sql, args.stage)?;
    permit(sql, now_ms)?;
    if stack.is_none() {
        sql.exec("INSERT INTO v2_ids(id) VALUES (?1)", &[Value::text(args.stack)])?;
        sql.exec(
            "INSERT INTO v2_stacks(stack, project, name) VALUES (?1, ?2, ?3)",
            &[Value::text(args.stack), Value::text(args.project), Value::text(args.stack_name)],
        )?;
    }
    sql.exec("INSERT INTO v2_ids(id) VALUES (?1)", &[Value::text(args.stage)])?;
    let locator = format!("stage:{}", args.stage);
    sql.exec(
        "INSERT INTO v2_bindings(stage, stack, project, project_name, stack_name, stage_name,
                                 locator, registered_at, binding_generation)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1)",
        &[
            Value::text(args.stage),
            Value::text(args.stack),
            Value::text(args.project),
            Value::text(project_name),
            Value::text(args.stack_name),
            Value::text(args.stage_name),
            Value::text(&locator),
            Value::int(generation),
        ],
    )?;
    advance(sql, generation)?;
    Ok(Response::json(
        200,
        &Binding {
            address,
            binding_generation: 1,
            locator,
            project: args.project.into(),
            registered_at: generation,
            stack: args.stack.into(),
            stage: args.stage.into(),
            store: args.store.into(),
        },
    ))
}
