//! The index object: every stage that has taken a lease, for `state list` and
//! `state destroy`.

use crate::front::not_found;
use crate::http::{Method, Request, Response};
use crate::names::valid_name;
use crate::sql::{Sql, SqlError, Value};
use crate::wire::{ErrorBody, StageName, Stages};

/// The request the front sends the index before forwarding a lease take.
pub fn register_request(stack: &str, stage: &str) -> Request {
    Request::new(Method::Post, "/v1/stages")
        .json(&StageName { stack: stack.to_owned(), stage: stage.to_owned() })
}

/// Answer one request to the index. Run in one transaction, like [`crate::stage::handle`].
pub fn handle<S: Sql + ?Sized>(sql: &S, request: &Request) -> Result<Response, SqlError> {
    match (request.method, request.path.as_str()) {
        (Method::Get, "/v1/stages") => list(sql, request),
        (Method::Post, "/v1/stages") => {
            let Ok(name) = serde_json::from_slice::<StageName>(&request.body) else {
                return Ok(Response::error(400, &ErrorBody::new("bad_request", "bad JSON body")));
            };
            if !valid_name(&name.stack) || !valid_name(&name.stage) {
                return Ok(Response::error(400, &ErrorBody::new("bad_request", "bad stage name")));
            }
            sql.exec(
                "CREATE TABLE IF NOT EXISTS state_index (
                    stack TEXT NOT NULL, stage TEXT NOT NULL, PRIMARY KEY (stack, stage)
                )",
                &[],
            )?;
            sql.exec(
                "INSERT INTO state_index (stack, stage) VALUES (?1, ?2)
                 ON CONFLICT (stack, stage) DO NOTHING",
                &[Value::text(name.stack), Value::text(name.stage)],
            )?;
            Ok(Response::empty())
        }
        _ => Ok(not_found()),
    }
}

/// The most stages one page of `GET /v1/stages` holds, and its default.
pub const PAGE_STAGES: usize = 1_000;

fn list<S: Sql + ?Sized>(sql: &S, request: &Request) -> Result<Response, SqlError> {
    let bad = |message: &str| Ok(Response::error(400, &ErrorBody::new("bad_request", message)));
    let limit = match request.query_value("limit") {
        None => PAGE_STAGES,
        Some(text) => match text.parse::<usize>() {
            Ok(n) if (1..=PAGE_STAGES).contains(&n) => n,
            _ => return bad("limit must be 1 to 1000"),
        },
    };
    let after = match request.query_value("after") {
        None => (String::new(), String::new()),
        Some(text) => match text.split_once('/') {
            Some((stack, stage)) if valid_name(stack) && valid_name(stage) => {
                (stack.to_owned(), stage.to_owned())
            }
            _ => return bad("after is STACK/STAGE"),
        },
    };
    let exists = !sql
        .query("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'state_index'", &[])?
        .is_empty();
    let mut stages = Vec::new();
    if exists {
        let rows = sql.query(
            "SELECT stack, stage FROM state_index WHERE (stack, stage) > (?1, ?2)
             ORDER BY stack, stage LIMIT ?3",
            &[
                Value::text(after.0),
                Value::text(after.1),
                Value::int(u64::try_from(limit + 1).unwrap_or(u64::MAX)),
            ],
        )?;
        for row in rows {
            let mut columns = row.into_iter();
            if let (Some(stack), Some(stage)) = (
                columns.next().and_then(Value::into_text),
                columns.next().and_then(Value::into_text),
            ) {
                stages.push(StageName { stack, stage });
            }
        }
    }
    let more = stages.len() > limit;
    stages.truncate(limit);
    let next = more.then(|| stages.last().map(|s| format!("{}/{}", s.stack, s.stage))).flatten();
    Ok(Response::json(200, &Stages { stages, next }))
}
