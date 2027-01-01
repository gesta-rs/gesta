//! Protocol 2 uses an explicitly initialized registry, independent of lease discovery.

pub(crate) mod inventory;
pub mod objects;
pub mod writer;

use crate::http::{Request, Response};
use crate::sql::{Sql, SqlError};

/// Answer an authenticated protocol 2 inventory request in one index transaction.
/// The caller must roll back on `Err`, including failure to persist a receipt.
pub fn inventory(sql: &impl Sql, req: &Request, now_ms: u64) -> Result<Response, SqlError> {
    inventory::handle(sql, req, now_ms).or_else(inventory::Failure::into_response)
}

/// Start a request the front authenticated. A 202 is a private continuation.
pub fn index(sql: &impl Sql, req: &Request, now_ms: u64) -> Result<Response, SqlError> {
    if req.path == writer::CHECK {
        writer::check_route(sql, req, now_ms)
    } else if writer::matches(req) {
        writer::begin(sql, req, now_ms)
    } else {
        inventory(sql, req, now_ms)
    }
}

/// Private stub target. Never exposed by the front.
pub const PARTICIPANT: &str = "/internal/writer";

/// Only the registry chooses the stage locator. Never derive it from a client request.
pub fn continuation(response: &Response) -> Result<writer::Rpc, SqlError> {
    serde_json::from_slice(&response.body)
        .map_err(|_| SqlError("invalid writer continuation".into()))
}

pub fn unavailable() -> Response {
    Response::json(503, &serde_json::json!({"error":"authority_unavailable"}))
}

/// Decode only messages sent to the private stub for the receiving authority.
pub fn participant(
    sql: &impl Sql,
    body: &[u8],
    stage: bool,
    now_ms: u64,
) -> Result<Response, SqlError> {
    let rpc: writer::Rpc =
        serde_json::from_slice(body).map_err(|_| SqlError("invalid participant message".into()))?;
    if rpc.locator.is_some() != stage {
        return Err(SqlError("wrong participant".into()));
    }
    writer::participant(sql, &rpc, now_ms)
}
