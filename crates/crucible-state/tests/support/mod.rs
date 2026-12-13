//! Requests to one stage, `app/test`, of an in-process store.
#![allow(dead_code)]

use crucible_state::http::{Method, Request, Response};
use crucible_state::server::Server;
use crucible_state::wire::{ErrorBody, Lease, RowsPage};
use crucible_state::{PROTOCOL, encode_segment};
use serde::de::DeserializeOwned;
use serde_json::json;

pub const TOKEN: &str = "test-token";

pub fn server() -> Server {
    let server = Server::new(TOKEN);
    server.set_now(1_000_000);
    server
}

/// A request with the token and protocol header, to `/v1/s/app/test{rest}`.
pub fn at(method: Method, rest: &str) -> Request {
    Request::new(method, format!("/v1/s/app/test{rest}"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("crucible-state-protocol", PROTOCOL.to_string())
}

pub fn json<T: DeserializeOwned>(response: &Response) -> T {
    serde_json::from_slice(&response.body)
        .unwrap_or_else(|e| panic!("{e}: {}", String::from_utf8_lossy(&response.body)))
}

pub fn take(server: &Server, holder: &str, nonce: &str, ttl_ms: u64) -> Response {
    server.serve(
        &at(Method::Post, "/lease")
            .json(&json!({ "holder": holder, "nonce": nonce, "ttl_ms": ttl_ms })),
    )
}

pub fn token(server: &Server, holder: &str, nonce: &str) -> u64 {
    let response = take(server, holder, nonce, 60_000);
    assert_eq!(response.status, 200, "{}", String::from_utf8_lossy(&response.body));
    json::<Lease>(&response).token
}

pub fn put(server: &Server, token: u64, request: &str, fqn: &str, bytes: &[u8]) -> Response {
    server.serve(
        &at(Method::Put, &format!("/rows/{}", encode_segment(fqn)))
            .header("crucible-lease", token.to_string())
            .header("crucible-request", request)
            .body(bytes.to_vec()),
    )
}

pub fn delete(server: &Server, token: u64, request: &str, fqn: &str) -> Response {
    server.serve(
        &at(Method::Delete, &format!("/rows/{}", encode_segment(fqn)))
            .header("crucible-lease", token.to_string())
            .header("crucible-request", request),
    )
}

pub fn rows(server: &Server) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let mut request = at(Method::Get, "/rows");
        if let Some(after) = &after {
            request = request.query("after", after);
        }
        let response = server.serve(&request);
        assert_eq!(response.status, 200);
        let page: RowsPage = json(&response);
        out.extend(page.rows.into_iter().map(|r| (r.fqn, r.bytes)));
        match page.next {
            Some(next) => after = Some(next),
            None => return out,
        }
    }
}

pub fn error(response: &Response) -> ErrorBody {
    json(response)
}
