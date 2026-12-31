//! The Worker's entry: the protocol check, the bearer token, and which object answers.

use sha2::{Digest, Sha256};

use crate::PROTOCOL;
use crate::http::{Method, PROTOCOL_HEADER, Request, Response};
use crate::names::valid_name;
use crate::wire::{ErrorBody, Version};

/// Where a request goes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    /// Answer now: the version, or a refusal.
    Respond(Response),
    /// Forward to the stage object `{stack}/{stage}`. When `register` is set (a lease take),
    /// first list the stage in the index with [`index::register_request`](crate::index::register_request),
    /// so the index never misses a stage that holds rows.
    Stage { stack: String, stage: String, register: bool },
    /// Forward to the index object.
    Index,
}

/// Decide where `request` goes. `secret` is the store's token; without one, every request but
/// the version is refused.
///
/// The routes, with `…` for `/v1/s/{stack}/{stage}`:
///
/// | route | answers |
/// |---|---|
/// | `GET /v1/version` | `{"protocol": 1}`; the one route that takes no token |
/// | `GET /v1/stages?after=STACK/STAGE&limit=N` | the stages that have taken a lease, in name order, up to 1,000 a page, and `next` when more follow |
/// | `POST …/lease` | takes the lease, given `{holder, nonce, ttl_ms}`: `{token, expires_at}`. A repeat with the same nonce gets the same lease |
/// | `PUT …/lease/{token}` | renews the lease |
/// | `DELETE …/lease/{token}` | releases the lease |
/// | `DELETE …/lease` | breaks whatever lease is held, and advances the token (`unlock`): `{holder}` |
/// | `GET …/rows?after=FQN&limit=N` | a page of rows in fqn order, up to 256 rows or 4 MiB |
/// | `PUT …/rows/{fqn}`, `DELETE …/rows/{fqn}` | writes or deletes a row |
/// | `GET …/keyring`, `PUT …/keyring` | the keyring |
/// | `GET`, `PUT`, `DELETE …/outputs` | the outputs record |
/// | `GET`, `PUT`, `DELETE …/moved` | the moved marker: the store the stage moved to, as UTF-8 |
/// | `PUT …/migrated` | logs that the stage arrived from another store; the log restores nothing older |
/// | `GET …/summary` | `{rows, holder, expires_at, moved}` |
/// | `GET …/history?before=SEQ&limit=N` | the version log, newest first, up to 256 entries a page, and the oldest seq it can restore |
/// | `PUT …/history/{seq}` | replaces a log entry's sealed bytes, when the data key is rotated |
///
/// Every request but the version sends `gesta-state-protocol` and `Authorization: Bearer
/// TOKEN`. Every write sends `gesta-lease` and `gesta-request`, and a break may send
/// `gesta-request`. Errors answer JSON `{error, message}`:
///
/// | status | `error` | when |
/// |---|---|---|
/// | 400 | `bad_request` | a bad name, fqn, id, number or body |
/// | 401 | `unauthorized` | no token, or the wrong one |
/// | 404 | `not_found` | no such route, row, record or log entry |
/// | 409 | `lease_held` | taking a lease another run holds; with `holder` and `expires_at` |
/// | 409 | `lease_lost` | writing, renewing or releasing with a token that is no longer the stage's; with `holder` |
/// | 413 | `too_large` | a value over 4 MiB |
/// | 426 | `protocol` | no protocol header, or another protocol; with `protocol` |
/// | 500 | `internal` | the store's SQL failed; nothing was written |
pub fn route(request: &Request, secret: Option<&str>) -> Route {
    let target = split(&request.path);
    if let Some(Target::Version) = target {
        return match request.method {
            Method::Get => Route::Respond(Response::json(200, &Version { protocol: PROTOCOL })),
            _ => Route::Respond(not_found()),
        };
    }
    if request.header_value(PROTOCOL_HEADER) != Some(PROTOCOL.to_string().as_str()) {
        let mut body = ErrorBody::new(
            "protocol",
            format!("this store speaks protocol {PROTOCOL}; send {PROTOCOL_HEADER}: {PROTOCOL}"),
        );
        body.protocol = Some(PROTOCOL);
        return Route::Respond(Response::error(426, &body));
    }
    if !authorized(request, secret) {
        return Route::Respond(Response::error(
            401,
            &ErrorBody::new("unauthorized", "a valid bearer token is required"),
        ));
    }
    match target {
        Some(Target::Stages) => Route::Index,
        Some(Target::Stage { stack, stage, .. }) => Route::Stage {
            stack: stack.to_owned(),
            stage: stage.to_owned(),
            register: request.method == Method::Post && request.path.ends_with("/lease"),
        },
        Some(Target::Version) | None => Route::Respond(not_found()),
    }
}

/// Route only the isolated protocol 2 test store. Never fall back to lease-driven
/// registration. The index resolves stage ids before any private stage call.
pub fn route_v2(request: &Request, secret: Option<&str>) -> Route {
    use serde_json::json;
    let answer = |status, body| Route::Respond(Response::json(status, &body));
    let path = request.path.as_str();
    if request.method == Method::Get && path == "/v2/version" && request.query.is_empty() {
        return answer(200, json!({"protocol":2}));
    }
    let unique = |key: &str| {
        request.headers.iter().filter(|(k, _)| k.eq_ignore_ascii_case(key)).count() == 1
    };
    if !unique(PROTOCOL_HEADER) || request.header_value(PROTOCOL_HEADER) != Some("2") {
        return answer(426, json!({"error":"protocol","protocol":2}));
    }
    if !unique("authorization") || !authorized(request, secret) {
        return answer(401, json!({"error":"unauthorized"}));
    }
    if crate::v2::writer::matches(request) || crate::v2::writer::stage_route(request) {
        return Route::Index;
    }
    match (request.method, path) {
        (Method::Get, "/v2/identity" | "/v2/stages" | "/v2/lookup")
        | (Method::Post, "/v2/initialize" | "/v2/projects" | "/v2/register") => Route::Index,
        (Method::Get, path)
            if path.strip_prefix("/v2/stages/").is_some_and(|id| !id.contains('/')) =>
        {
            Route::Index
        }
        _ => answer(404, json!({"error":"not_found"})),
    }
}

/// Compare digests, so the time taken says nothing about the token's length or contents.
fn authorized(request: &Request, secret: Option<&str>) -> bool {
    let (Some(secret), Some(given)) = (
        secret.filter(|s| !s.is_empty()),
        request.header_value("authorization").and_then(|v| v.strip_prefix("Bearer ")),
    ) else {
        return false;
    };
    let (a, b) = (Sha256::digest(secret.as_bytes()), Sha256::digest(given.as_bytes()));
    a.iter().zip(b.iter()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

pub(crate) fn not_found() -> Response {
    Response::error(404, &ErrorBody::new("not_found", "no such route"))
}

/// A path, split into what the store serves.
pub(crate) enum Target<'a> {
    Version,
    Stages,
    /// `/v1/s/{stack}/{stage}/{rest…}`, with valid names.
    Stage {
        stack: &'a str,
        stage: &'a str,
        rest: Vec<&'a str>,
    },
}

pub(crate) fn split(path: &str) -> Option<Target<'_>> {
    let mut parts = path.strip_prefix("/v1/")?.split('/');
    match parts.next()? {
        "version" if parts.next().is_none() => Some(Target::Version),
        "stages" if parts.next().is_none() => Some(Target::Stages),
        "s" => {
            let (stack, stage) = (parts.next()?, parts.next()?);
            (valid_name(stack) && valid_name(stage)).then(|| Target::Stage {
                stack,
                stage,
                rest: parts.collect(),
            })
        }
        _ => None,
    }
}
