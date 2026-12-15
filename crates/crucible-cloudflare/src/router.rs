use crucible_core::{Address, Context, Json, ObjectKind, SendMeta, StreamId};
use crucible_host::{
    CommandRequest, CommandResponse, DecideRequest, Domain, RevealRequest, RevealResponse,
    Snapshot, Token, reveal,
};
use serde::{Deserialize, Serialize};
use worker::{Method, Request, Response};

use crate::{
    Client, ClientError,
    protocol::{error_response, json_response},
};

/// Header carrying a command's idempotency key. Required: a resend must reuse it.
pub const IDEMPOTENCY_KEY: &str = "idempotency-key";
/// Optional header tying a command to the work that caused it; defaults to the command id.
pub const CORRELATION_ID: &str = "x-correlation-id";
/// Optional request header: a consistency token from an earlier receipt. The command's events are
/// stamped after that receipt's ([`crucible_core::hlc`]) and carry its view-key marks, so they
/// reach each ordered view key after what the receipt's command sent there.
pub const AFTER: &str = "crucible-after";

/// A ready-made HTTP front for a model.
///
/// | route | answers |
/// |---|---|
/// | `POST /cmd/{aggregate}/{id}/{command}` + `Idempotency-Key`, body = command JSON | `200` accepted, `422` rejected, `409` id reused; body = the outcome |
/// | `POST /decide/{decision}` + `Idempotency-Key`, body = the decision's command JSON | as a command: `200` accepted (the receipt's `parts` name each instance's events), `422` rejected, `409` id reused. `503` `Held` or `Pending` with `Retry-After: 1`, or `Contended`: send it again with the same key |
/// | `GET /view/{view}/{key}` | `200` `{version, state}` |
/// | `GET /view/{view}/{key}?after={token}` | as above once the key reflects the commands whose receipts carried `token` (merged tokens wait for all); `202` with the state so far if `CRUCIBLE_READ_WAIT_MS` runs out, or at once for an overflowed token (a receipt's `token_overflowed`) |
/// | `GET /view/{view}/{key}?reveal=1` (with `after` or without) | as above, each sealed value in the state replaced by its plaintext, or by its `forgotten` form. Only with [`Router::reveal_views`]: `400` without it, `403` when its hook refuses, `502` naming the subject when a value cannot be revealed |
///
/// With [`Router::admin`], also the routes below. They expose every object's state: enable them
/// only for tests and operators. `{kind}` is `agg`, `view`, `policy` or `saga`.
///
/// | admin route | answers |
/// |---|---|
/// | `GET /_crucible/manifest` | `200` the model's manifest |
/// | `GET /_crucible/read/{kind}/{name}/{key}` | `200` the object's version and state |
/// | `GET /_crucible/dead/{kind}/{name}/{key}` | `200` the object's dead letters |
/// | `GET /_crucible/pending/{kind}/{name}/{key}` | `200` `{pending}`: messages waiting in its outbox |
/// | `GET /_crucible/storage/{kind}/{name}/{key}` | `200` `{bytes}`: the storage it uses |
/// | `GET /_crucible/events/{aggregate}/{id}?after=&limit=` | `200` its history after `after` (default 0), at most `limit` events (default 1000), as stored: archived segments, then local rows |
/// | `POST /_crucible/backfill/{view\|projection}/{name}` | `202` the backfill run's status, once started (or, over a complete run, another round begun); safe to repeat. `409` if the run has another plan, `404` for an unknown consumer |
/// | `GET /_crucible/backfill/{view\|projection}/{name}` | `200` the run's status: `idle`, `discovering`, `merging` or `complete`, each pass's counts and times, late sources, up to 20 hot keys |
/// | `POST /_crucible/touch`, body `{"ids": [...]}` | `200` `{touched, missing}`: wakes each object by its Durable Object id, at most 100; an id with no object behind it creates none |
/// | `POST /_crucible/reveal`, body `{"sealed": [...]}` | `200` `{"revealed": [...]}`: what each sealed value holds, in order ([`crucible_host::Domain::reveal`]) |
/// | `POST /_crucible/forget/{subject}` | `200` `{}`: the named subject is forgotten, for good ([`crucible_host::Domain::forget`]); `400` for a malformed subject or a model without a vault |
///
/// Ids and keys are URL path segments: percent-encode them (they may contain `/`). An id or key
/// that makes an object name over [`crucible_core::MAX_OBJECT_NAME_LEN`] bytes (1,024, counting
/// `{model}.{kind}:{name}/`) answers `400` before any object is reached.
pub struct Router<'a> {
    client: &'a Client,
    admin: bool,
    context: Context,
    reveal_views: Option<RevealHook<'a>>,
}

/// A command's or decision's outcome: `200` accepted, `422` rejected, `409` id reused.
fn outcome(response: &CommandResponse) -> Result<Response, Failure> {
    let status = match response {
        CommandResponse::Accepted { .. } => 200,
        CommandResponse::Rejected { .. } => 422,
        CommandResponse::CommandIdReused { .. } => 409,
    };
    json_response(response, status).map_err(|e| Failure::BadRequest(e.to_string()))
}

/// Whether a request may read view `view`'s key `key` revealed ([`Router::reveal_views`]).
type RevealHook<'a> = Box<dyn Fn(&Request, &str, &str) -> bool + 'a>;

enum Failure {
    Client(ClientError),
    BadRequest(String),
    Forbidden(String),
    NotFound(String),
    BadGateway(String),
}

impl From<ClientError> for Failure {
    fn from(error: ClientError) -> Self {
        Failure::Client(error)
    }
}

impl<'a> Router<'a> {
    pub fn new(client: &'a Client) -> Self {
        Self { client, admin: false, context: Context::new(), reveal_views: None }
    }

    /// Answer `GET /view/{view}/{key}?reveal=1` with each sealed value in the state revealed,
    /// when `hook(request, view, key)` allows it: the app's authorization. Each distinct subject
    /// in the state costs one call to its holder.
    pub fn reveal_views(mut self, hook: impl Fn(&Request, &str, &str) -> bool + 'a) -> Self {
        self.reveal_views = Some(Box::new(hook));
        self
    }

    /// Expose the `/_crucible/*` routes.
    pub fn admin(mut self, enabled: bool) -> Self {
        self.admin = enabled;
        self
    }

    /// Context passed to `decide` with every command (e.g. the authenticated actor). It is part
    /// of the idempotency fingerprint, so derive it from the request's credentials, never from
    /// per-attempt data.
    pub fn context(mut self, context: Context) -> Self {
        self.context = context;
        self
    }

    pub async fn serve(&self, req: Request) -> worker::Result<Response> {
        match self.route(req).await {
            Ok(response) => Ok(response),
            Err(Failure::Client(error)) => {
                error_response(error.status(), &error.to_string(), error.retryable(), error.defer())
            }
            Err(Failure::BadRequest(error)) => error_response(400, &error, false, None),
            Err(Failure::Forbidden(error)) => error_response(403, &error, false, None),
            Err(Failure::NotFound(error)) => error_response(404, &error, false, None),
            Err(Failure::BadGateway(error)) => error_response(502, &error, true, None),
        }
    }

    async fn route(&self, mut req: Request) -> Result<Response, Failure> {
        let url = req.url().map_err(|e| Failure::BadRequest(e.to_string()))?;
        let segments: Vec<String> = url
            .path_segments()
            .into_iter()
            .flatten()
            .filter(|segment| !segment.is_empty())
            .map(|segment| {
                percent_decode(segment)
                    .ok_or_else(|| Failure::BadRequest(format!("bad path segment {segment}")))
            })
            .collect::<Result<_, _>>()?;
        let segments: Vec<&str> = segments.iter().map(String::as_str).collect();
        let method = req.method();
        match (method, segments.as_slice()) {
            (Method::Post, ["cmd", aggregate, id @ .., command]) if !id.is_empty() => {
                let payload = body(&mut req).await?;
                let request = CommandRequest {
                    command: command.to_string(),
                    payload,
                    meta: self.meta(&req)?,
                };
                let target = Address::aggregate(*aggregate, id.join("/"));
                outcome(&self.client.command(&target, &request).await?)
            }
            (Method::Post, ["decide", decision]) => {
                let payload = body(&mut req).await?;
                let meta = self.meta(&req)?;
                let request = DecideRequest { decision: decision.to_string(), payload, meta };
                outcome(&self.client.decision(&request).await?)
            }
            (Method::Get, ["view", view, key @ ..]) if !key.is_empty() => {
                let key = key.join("/");
                let target = Address::view(*view, &key);
                let revealed =
                    url.query_pairs().any(|(name, value)| name == "reveal" && value == "1");
                if revealed {
                    let hook = self.reveal_views.as_ref().ok_or_else(|| {
                        Failure::BadRequest(
                            "?reveal=1 is not enabled (Router::reveal_views)".into(),
                        )
                    })?;
                    if !hook(&req, view, &key) {
                        return Err(Failure::Forbidden(format!("cannot reveal {view}/{key}")));
                    }
                }
                let (mut snapshot, status) =
                    match url.query_pairs().find(|(name, _)| name == "after") {
                        None => (self.client.read(&target).await?, 200),
                        Some((_, token)) => {
                            let token = Token::decode(&token)
                                .map_err(|e| Failure::BadRequest(e.to_string()))?;
                            let read = self.client.read_after(&target, &token).await?;
                            (read.snapshot, if read.caught_up { 200 } else { 202 })
                        }
                    };
                if revealed {
                    self.reveal_state(&mut snapshot).await?;
                }
                json_response(&snapshot, status).map_err(|e| Failure::BadRequest(e.to_string()))
            }
            (Method::Get, ["_crucible", rest @ ..]) if self.admin => {
                let query = url.query_pairs().into_owned().collect::<Vec<_>>();
                self.admin_route(rest, &query).await
            }
            (Method::Post, ["_crucible", "backfill", kind @ ("view" | "projection"), name])
                if self.admin =>
            {
                let status = self.client.backfill(&format!("{kind}:{name}")).await?;
                json_response(&status, 202).map_err(|e| Failure::BadRequest(e.to_string()))
            }
            (Method::Post, ["_crucible", "reveal"]) if self.admin => {
                let request: RevealRequest = serde_json::from_value(body(&mut req).await?)
                    .map_err(|e| Failure::BadRequest(format!("body: {e}")))?;
                ok(&RevealResponse { revealed: self.client.reveal(&request.sealed).await? })
            }
            (Method::Post, ["_crucible", "forget", subject]) if self.admin => {
                self.client.forget(subject).await?;
                ok(&serde_json::json!({}))
            }
            (Method::Post, ["_crucible", "touch"]) if self.admin => {
                let ids: TouchRequest = serde_json::from_value(body(&mut req).await?)
                    .map_err(|e| Failure::BadRequest(format!("body: {e}")))?;
                ok(&self.client.touch(&ids.ids).await?)
            }
            (method, _) => Err(Failure::NotFound(format!("no route {method:?} {}", url.path()))),
        }
    }

    /// Replace each sealed value in `snapshot`'s state with what it holds.
    async fn reveal_state(&self, snapshot: &mut Snapshot) -> Result<(), Failure> {
        let sealed = reveal::sentinels(&snapshot.state);
        if sealed.is_empty() {
            return Ok(());
        }
        let answers = self.client.reveal(&sealed).await?;
        reveal::substitute(&mut snapshot.state, answers)
            .map_err(|failure| Failure::BadGateway(failure.to_string()))
    }

    /// A command's or decision's meta from the request's headers: its idempotency key
    /// (required), correlation and causes, and the router's context.
    fn meta(&self, req: &Request) -> Result<SendMeta, Failure> {
        let header = |name: &str| req.headers().get(name).ok().flatten();
        let command_id = header(IDEMPOTENCY_KEY)
            .ok_or_else(|| Failure::BadRequest(format!("missing {IDEMPOTENCY_KEY} header")))?;
        let correlation_id = header(CORRELATION_ID).unwrap_or_else(|| command_id.clone());
        // After a token: the command's events are stamped after it, and its deliveries wait for
        // the view keys the token reached.
        let (hlc, marks) = match header(AFTER) {
            None => (0, Vec::new()),
            Some(token) => {
                let token = Token::decode(&token)
                    .map_err(|e| Failure::BadRequest(format!("{AFTER}: {e}")))?;
                (token.hlc(), token.causes())
            }
        };
        Ok(SendMeta { command_id, correlation_id, context: self.context.clone(), hlc, marks })
    }

    async fn admin_route(
        &self,
        rest: &[&str],
        query: &[(String, String)],
    ) -> Result<Response, Failure> {
        let number = |name: &str, default: u64| -> Result<u64, Failure> {
            match query.iter().find(|(k, _)| k == name) {
                None => Ok(default),
                Some((_, v)) => v.parse().map_err(|_| Failure::BadRequest(format!("bad {name}"))),
            }
        };
        match rest {
            ["manifest"] => ok(&self.client.model().manifest()),
            ["backfill", kind @ ("view" | "projection"), name] => {
                ok(&self.client.backfill_status(&format!("{kind}:{name}")).await?)
            }
            ["events", aggregate, id @ ..] if !id.is_empty() => {
                let stream = StreamId::new(*aggregate, id.join("/"));
                let limit = usize::try_from(number("limit", 1_000)?).unwrap_or(usize::MAX);
                ok(&self.client.events(&stream, number("after", 0)?, limit).await?)
            }
            [op, kind, name, key @ ..] if !key.is_empty() => {
                let kind = ObjectKind::from_tag(kind)
                    .ok_or_else(|| Failure::NotFound(format!("no object kind {kind}")))?;
                let target = Address::new(kind, *name, key.join("/"));
                match *op {
                    "read" => ok(&self.client.read(&target).await?),
                    "dead" => ok(&self.client.dead_letters(&target).await?),
                    "pending" => {
                        ok(&serde_json::json!({ "pending": self.client.pending(&target).await? }))
                    }
                    "storage" => {
                        ok(&serde_json::json!({ "bytes": self.client.storage(&target).await? }))
                    }
                    other => Err(Failure::NotFound(format!("no admin route {other}"))),
                }
            }
            _ => Err(Failure::NotFound("no such admin route".into())),
        }
    }
}

/// The body of `POST /_crucible/touch`.
#[derive(Deserialize)]
struct TouchRequest {
    ids: Vec<String>,
}

fn ok(value: &impl Serialize) -> Result<Response, Failure> {
    json_response(value, 200).map_err(|e| Failure::BadRequest(e.to_string()))
}

/// The request body as JSON; an empty body is `null` (unit commands).
async fn body(req: &mut Request) -> Result<Json, Failure> {
    let text = req.text().await.map_err(|e| Failure::BadRequest(e.to_string()))?;
    if text.trim().is_empty() {
        return Ok(Json::Null);
    }
    serde_json::from_str(&text).map_err(|e| Failure::BadRequest(format!("body is not JSON: {e}")))
}

/// Decodes `%XX` escapes; `None` for a malformed escape or non-UTF-8 result.
fn percent_decode(segment: &str) -> Option<String> {
    fn hex(byte: u8) -> Option<u8> {
        char::from(byte).to_digit(16).and_then(|d| u8::try_from(d).ok())
    }
    let mut bytes = segment.bytes();
    let mut out = Vec::with_capacity(segment.len());
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let high = hex(bytes.next()?)?;
            let low = hex(bytes.next()?)?;
            out.push(high << 4 | low);
        } else {
            out.push(byte);
        }
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod tests {
    use super::percent_decode;

    #[test]
    fn percent_decoding() {
        assert_eq!(percent_decode("a%2Fb%3A1").as_deref(), Some("a/b:1"));
        assert_eq!(percent_decode("caf%C3%A9").as_deref(), Some("café"));
        assert_eq!(percent_decode("plain").as_deref(), Some("plain"));
        assert_eq!(percent_decode("bad%2"), None);
        assert_eq!(percent_decode("bad%zz"), None);
        assert_eq!(percent_decode("%FF"), None);
    }
}
