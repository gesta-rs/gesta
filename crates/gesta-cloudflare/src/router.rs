use futures_util::StreamExt;
use gesta_core::{Address, Context, DELETE_REWRITE, Json, ObjectKind, SendMeta, StreamId};
use gesta_host::{
    CommandRequest, CommandResponse, DecideRequest, Domain, ProjectionRead, Resume, RevealRequest,
    RevealResponse, RewriteRequest, RewriteResponse, Snapshot, Token, reveal,
    watch::{Cursor, Mode},
};
use serde::{Deserialize, Serialize};
use worker::{Method, Request, Response, Url};

use crate::{
    Client, ClientError,
    protocol::{error_response, json_response, upgrades},
};

/// Header carrying a command's idempotency key. Required: a resend must reuse it.
pub const IDEMPOTENCY_KEY: &str = "idempotency-key";
/// Optional header tying a command to the work that caused it; defaults to the command id.
pub const CORRELATION_ID: &str = "x-correlation-id";
/// Optional request header: a signed consistency token from an earlier receipt or merge. The
/// command's or decision's events follow its stamp and inherit its view and projection marks.
/// An invalid token answers `400` before any object is contacted.
pub const AFTER: &str = "gesta-after";

/// A ready-made HTTP front for a model.
///
/// | route | answers |
/// |---|---|
/// | `POST /cmd/{aggregate}/{id}/{command}` + `Idempotency-Key`, body = command JSON | `200` accepted, `422` rejected, `409` id reused; body = the outcome |
/// | `POST /decide/{decision}` + `Idempotency-Key`, body = the decision's command JSON | as a command: `200` accepted (the receipt's `parts` name each instance's events), `422` rejected, `409` id reused. `503` `Held` or `Pending` with `Retry-After: 1`, or `Contended`: send it again with the same key |
/// | `POST /_gesta/tokens/merge`, body `{"left":"…","right":"…"}` | `200` `{"token":"…"}` signed for both dependencies. The empty string means no dependency. `400` for an invalid token or a body over 32,896 bytes. This is a client route, not an admin route |
/// | `GET /view/{view}/{key}` | `200` `{version, state}` |
/// | `GET /view/{view}/{key}?after={token}` | as above once the key reflects the commands whose receipts carried `token` (merged tokens wait for all); `202` with the state so far if `GESTA_READ_WAIT_MS` runs out, or at once for an overflowed token (a receipt's `token_overflowed`) |
/// | `GET /view/{view}/{key}?reveal=1` (with `after` or without) | as above, each sealed value in the state replaced by its plaintext, or by its `forgotten` form. Only with [`Router::reveal_views`]: `400` without it, `403` when its hook refuses, `502` naming the subject when a value cannot be revealed |
/// | `GET /projection/{name}?after={token}` | `200` `{caught_up: true, skipped}` once projection `name` (SQL or handler) holds every event `token` lists for it: each stream's source is asked, and waits up to `GESTA_READ_WAIT_MS`. `skipped` names the events dead-lettered on their way instead (`{stream, seq}`). A source that has not committed through the requested position is not caught up, even if it has never been written. `202` `{caught_up: false, stopped}` if the wait runs out first, `stopped` naming the streams whose lane to a handler is stopped, or at once for an overflowed token. `400` without a token, for an invalid one, or for one naming more than [`gesta_host::MAX_PROJECTED_STREAMS`] (32) of the projection's streams; `404` for a projection the model lacks. Only with [`Router::projection_reads`]: `404` without it, `403` when its hook refuses |
/// | `GET /watch/view/{view}/{key}?mode=&cursor=&after=` + `Upgrade: websocket` | `101` a WebSocket that pushes the key's frames ([`gesta_host::watch::Frame`]) as JSON text. `mode=state` (the default) sends the state after each change; `mode=events` replays the key's inbox, then follows it, only with [`Router::watch_view_events`] (`404` without it, `403` when its hook refuses): an inbox holds its sources' events. `cursor` resumes after the last frame the client holds; `after={token}`, on a state watch only, waits as a read after a token does, and the first frame says whether the key caught up. `400` for a bad mode, cursor or token or a cursor past the log's end; `426` without the upgrade; `503` + `Retry-After` while a refold runs or when the object holds `GESTA_WATCH_MAX_SOCKETS` sockets. The socket accepts only `ping` (answered `pong`; anything else closes it with `1003`) and closes with `4001` at `GESTA_WATCH_MAX_AGE_MS`, or `1011` when a push fails: reconnect with the cursor |
/// | `GET /watch/aggregate/{aggregate}/{id}?mode=&cursor=` + `Upgrade: websocket` | as above, for an aggregate instance and its event log. Only with [`Router::watch_aggregates`]: `404` without it, `403` when its hook refuses |
/// | `POST /rewrite/{aggregate}/{id}/{rewrite}` + `Idempotency-Key` (the rewrite's id), body = the rewrite's input JSON | the instance's history rewritten ([`gesta_core::Rewrite`]). `200` done (the receipt), `202` still running after `GESTA_READ_WAIT_MS` (its progress: send it again with the same key), `422` failed (stopped at an event it could not rewrite, or by a rollback), `409` the id was used for another rewrite. `404` for a rewrite the aggregate does not have; `503` `Rewriting` while another rewrite runs, `Held`, or `Undeclared` while a consumer that may hold copies is not declared by this build, with `Retry-After`. Only with [`Router::rewrites`]: `404` without it, `403` when its hook refuses |
/// | `POST /delete/{aggregate}/{id}` + `Idempotency-Key` | the instance deleted ([`gesta_core::DELETE_REWRITE`]), answered as a rewrite. `404` for an aggregate not declared `.deletable()`. Only with [`Router::rewrites`], whose hook is asked with the rewrite `$delete` |
///
/// With [`Router::admin`], also the routes below. They expose every object's state: enable them
/// only for tests and operators. `{kind}` is `agg`, `view`, `policy` or `saga`, or `part` for one
/// partition of a split view's key, whose `{key}` is `{number}/{key}`.
///
/// | admin route | answers |
/// |---|---|
/// | `GET /_gesta/manifest` | `200` the model's manifest |
/// | `GET /_gesta/read/{kind}/{name}/{key}` | `200` the object's version and state |
/// | `GET /_gesta/dead/{kind}/{name}/{key}` | `200` the object's dead letters |
/// | `GET /_gesta/pending/{kind}/{name}/{key}` | `200` `{pending}`: messages waiting in its outbox |
/// | `GET /_gesta/storage/{kind}/{name}/{key}` | `200` `{bytes}`: the storage it uses |
/// | `GET /_gesta/events/{aggregate}/{id}?after=&limit=` | `200` its history after `after` (default 0), at most `limit` events (default 1000), as stored: archived segments, then local rows |
/// | `POST /_gesta/backfill/{view\|projection}/{name}` | `202` the backfill run's status, once started (or, over a complete run, another round begun); safe to repeat. `409` if the run has another plan, `404` for an unknown consumer |
/// | `GET /_gesta/backfill/{view\|projection}/{name}` | `200` the run's status: `idle`, `discovering`, `merging` or `complete`, each pass's counts and times, late sources, up to 20 hot keys |
/// | `POST /_gesta/rewrite/{rewrite}?run={run}` (body: the input) | `202` the rewrite run's status, once started; begun again with its input, it changes nothing. `409` if the run has other input, `404` for a rewrite the model lacks, `400` without `run`, for a run name outside 1 to 64 of `[a-z0-9-]` or input the rewrite cannot read |
/// | `POST /_gesta/rewrite/{rewrite}/close?run={run}` (no body) | Remove the completed run's input from the directory. `202` while closing, `200` once closed. Safe to repeat. `409` before completion, `400` for a missing run id or malformed name, `404` for an unknown rewrite. Once closed, later listings miss the run. Already queued rewrites can still arrive |
/// | `GET /_gesta/rewrite/{rewrite}?run={run}` | `200` the rewrite run's status: `idle`, `rewriting`, `complete`, `closing` or `closed`. Closing preserves instances reached, events changed, instances failed (`passes[0].counts`), up to 20 failures (each instance, and why in fixed words) and the original `finished` time. `closed_at` records when the directory finished closing |
/// | `GET /_gesta/projection/{name}` | `200` the projection's status ([`gesta_host::ProjectionStatus`]): `stopped` lanes and `open` breakers, with the first 1,000 in `lanes` (stream, lane, state, entry, error and since when). `unavailable` counts reported outages, with the first 1,000 in `outages` (stream, lane, `since`). Both lists are oldest first. Reports arrive asynchronously. An idle lane cannot detect an outage. `404` for a projection the model lacks |
/// | `POST /_gesta/projection/{name}/stopped?stream={aggregate}/{id}&action=replay\|skip` | `200` `{lane, change: "resumed"}`: `replay` gives the entry the stream's lane to handler `name` stopped behind fresh attempts and drops its dead letter; `skip` drops it, its dead letter kept, and the lane carries on. `409` `NotStopped` when the lane is not stopped, `400` for a bad stream or action, `404` for a projection the model lacks |
/// | `POST /_gesta/touch`, body `{"ids": [...]}` | `200` `{touched, missing}`: wakes each object by its Durable Object id, at most 100; an id with no object behind it creates none |
/// | `POST /_gesta/vault/bootstrap`, body `{model, namespace, ids, authoritative?, verify?}` | `200` `{registered}`: probe up to 100 Durable Object ids and index their key holders. `authoritative: true` requires each id to be a holder. After importing an authoritative inventory, attest it separately with `ids: []` and `verify: true`. A listing alone cannot establish coverage. Import invalidates previous rotation evidence |
/// | `POST /_gesta/vault/rotate/start`, body `{run, epoch, target}` | `200` rotation status. Start a pass from the current epoch to the loaded active root id, or resume the same pass. `409` for a conflicting run or epoch |
/// | `GET /_gesta/vault/rotate/status` | `200` the model, namespace, run, epoch, source and target root ids, active root id and binding ids, shards advanced and scanned, completion, `inventory_unverified` and failure category. Completion alone does not authorize removing a root |
/// | `POST /_gesta/reveal`, body `{"sealed": [...]}` | `200` `{"revealed": [...]}`: what each sealed value holds, in order ([`gesta_host::Domain::reveal`]) |
/// | `POST /_gesta/forget/{subject}` | `200` `{}`: the named subject is forgotten, for good ([`gesta_host::Domain::forget`]); `400` for a malformed subject or a model without a vault |
/// | `POST /_gesta/compact/{aggregate}/{id}` | `200` the instance compacted ([`gesta_core::Compaction`]): its history rolled up into events that rebuild its state, and what they stand for removed in the background. Asked again with nothing appended since, it answers the same. `422` if the roll-up does not rebuild the state, `404` for an aggregate the model declares no compaction for, `503` while the instance is held, rewriting or refolding, with `Retry-After` |
/// | `GET /_gesta/compact/{aggregate}/{id}` | `200` how its compaction stands: `version`, `base` (the version last rolled up), `floor` (the last position removed), `removing`, `removed` (events, in all), `holders` (consumers that hold copies of them), and, if set, `pinned` (what keeps the rest) and `error` (why the last step failed) |
/// | `GET /_gesta/hot/{view}/{key}` | `200` the key's `relays` (the numbers of those it sends its state to) and, for a split view, `parts`: each partition's last report (`part`, `rev`, `version`, `rewrites`, `merging`, and `at`, when the partition made it, in ms) |
/// | `POST /_gesta/rewrite/{aggregate}/{id}/{rewrite}`, `POST /_gesta/delete/{aggregate}/{id}` (`Idempotency-Key`) | as `POST /rewrite` and `POST /delete`, asking no hook |
///
/// Ids and keys are URL path segments: percent-encode them (they may contain `/`). An id or key
/// that makes an object name over [`gesta_core::MAX_OBJECT_NAME_LEN`] bytes (1,024, counting
/// `{model}.{kind}:{name}/`) answers `400` before any object is reached.
pub struct Router<'a> {
    client: &'a Client,
    admin: bool,
    context: Context,
    reveal_views: Option<Hook<'a>>,
    watch_aggregates: Option<Hook<'a>>,
    watch_view_events: Option<Hook<'a>>,
    rewrites: Option<RewriteHook<'a>>,
    projection_reads: Option<ProjectionHook<'a>>,
}

/// Whether a request may read projection `projection` after a token naming `streams`
/// ([`Router::projection_reads`]).
type ProjectionHook<'a> = Box<dyn Fn(&Request, &str, &[StreamId]) -> bool + 'a>;

/// Whether a request may rewrite aggregate `aggregate`'s instance `id` with rewrite `rewrite`,
/// `$delete` for a delete ([`Router::rewrites`]).
type RewriteHook<'a> = Box<dyn Fn(&Request, &str, &str, &str) -> bool + 'a>;

/// A rewrite's outcome: `200` done, `202` still running, `422` failed, `409` id reused.
fn rewrite_outcome(response: &RewriteResponse) -> Result<Response, Failure> {
    let status = match response {
        RewriteResponse::Done { .. } => 200,
        RewriteResponse::Accepted { .. } => 202,
        RewriteResponse::Failed { .. } => 422,
        RewriteResponse::RewriteIdReused { .. } => 409,
    };
    json_response(response, status).map_err(|e| Failure::BadRequest(e.to_string()))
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

/// Whether a request may read view `view`'s key `key` revealed ([`Router::reveal_views`]),
/// watch aggregate `aggregate`'s instance `id` ([`Router::watch_aggregates`]), or watch the
/// events view `view`'s key `key` applied ([`Router::watch_view_events`]).
type Hook<'a> = Box<dyn Fn(&Request, &str, &str) -> bool + 'a>;

enum Failure {
    Client(ClientError),
    BadRequest(String),
    Forbidden(String),
    NotFound(String),
    BadGateway(String),
    /// A watch asked for without `Upgrade: websocket`.
    UpgradeRequired,
}

impl From<ClientError> for Failure {
    fn from(error: ClientError) -> Self {
        Failure::Client(error)
    }
}

impl<'a> Router<'a> {
    pub fn new(client: &'a Client) -> Self {
        let context = Context::new();
        Self {
            client,
            admin: false,
            context,
            reveal_views: None,
            watch_aggregates: None,
            watch_view_events: None,
            rewrites: None,
            projection_reads: None,
        }
    }

    /// Serve `GET /projection/{name}?after={token}` to requests `hook(request, projection,
    /// streams)` allows, and `403` to the rest. Without it, the route answers `404`. `streams`
    /// are every stream the verified token names for the projection, at most
    /// [`gesta_host::MAX_PROJECTED_STREAMS`]. A signature does not grant access. Allow only
    /// callers entitled to know whether each lane is behind, stopped or dead-lettered an event.
    pub fn projection_reads(
        mut self,
        hook: impl Fn(&Request, &str, &[StreamId]) -> bool + 'a,
    ) -> Self {
        self.projection_reads = Some(Box::new(hook));
        self
    }

    /// Serve `POST /rewrite/{aggregate}/{id}/{rewrite}` and `POST /delete/{aggregate}/{id}` to
    /// requests `hook(request, aggregate, id, rewrite)` allows (`rewrite` is `$delete` for a
    /// delete), and `403` to the rest. Without it, both routes answer `404`. A rewrite changes
    /// stored history for good, and a delete removes it: allow only callers entitled to that.
    pub fn rewrites(mut self, hook: impl Fn(&Request, &str, &str, &str) -> bool + 'a) -> Self {
        self.rewrites = Some(Box::new(hook));
        self
    }

    /// Answer `GET /view/{view}/{key}?reveal=1` with each sealed value in the state revealed,
    /// when `hook(request, view, key)` allows it: the app's authorization. Each distinct subject
    /// in the state costs one call to its holder.
    pub fn reveal_views(mut self, hook: impl Fn(&Request, &str, &str) -> bool + 'a) -> Self {
        self.reveal_views = Some(Box::new(hook));
        self
    }

    /// Serve `GET /watch/aggregate/{aggregate}/{id}` to requests `hook(request, aggregate, id)`
    /// allows, and `403` to the rest. Without it, the route answers `404`. An aggregate's watch
    /// shows every event it stores: allow only callers entitled to the whole stream.
    pub fn watch_aggregates(mut self, hook: impl Fn(&Request, &str, &str) -> bool + 'a) -> Self {
        self.watch_aggregates = Some(Box::new(hook));
        self
    }

    /// Serve `GET /watch/view/{view}/{key}?mode=events` to requests `hook(request, view, key)`
    /// allows, and `403` to the rest. Without it, an events watch of a view answers `404`; a
    /// state watch needs no hook, since it shows what a read shows. A key's inbox holds the
    /// events of every source that feeds it, unfolded: for a view keyed by its source, the
    /// source's whole stream. Allow only callers entitled to those events.
    pub fn watch_view_events(mut self, hook: impl Fn(&Request, &str, &str) -> bool + 'a) -> Self {
        self.watch_view_events = Some(Box::new(hook));
        self
    }

    /// Expose the admin routes. `POST /_gesta/tokens/merge` needs no admin access.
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
            Err(Failure::UpgradeRequired) => {
                error_response(426, "a watch needs a websocket upgrade", false, None)
            }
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
            (Method::Post, ["_gesta", "tokens", "merge"]) => {
                let pair: MergeRequest = bounded_body(&mut req, MAX_MERGE_BODY).await?;
                let left = credential(&pair.left)?;
                let right = credential(&pair.right)?;
                let token = self.client.merge_tokens(&left, &right).await?;
                ok(&Merged { token: token.encode() })
            }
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
            (Method::Post, ["rewrite", aggregate, id @ .., rewrite]) if !id.is_empty() => {
                let id = id.join("/");
                self.allow_rewrite(&req, aggregate, &id, rewrite)?;
                let input = body(&mut req).await?;
                self.rewrite(&req, aggregate, &id, rewrite, input).await
            }
            (Method::Post, ["delete", aggregate, id @ ..]) if !id.is_empty() => {
                let id = id.join("/");
                self.allow_rewrite(&req, aggregate, &id, DELETE_REWRITE)?;
                self.rewrite(&req, aggregate, &id, DELETE_REWRITE, Json::Null).await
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
                            let token = credential(&token)?;
                            let read = self.client.read_after(&target, &token).await?;
                            (read.snapshot, if read.caught_up { 200 } else { 202 })
                        }
                    };
                if revealed {
                    self.reveal_state(&mut snapshot).await?;
                }
                json_response(&snapshot, status).map_err(|e| Failure::BadRequest(e.to_string()))
            }
            (Method::Get, ["projection", name]) => {
                let hook = self.projection_reads.as_ref().ok_or_else(|| {
                    Failure::NotFound(
                        "projection reads are not enabled (Router::projection_reads)".into(),
                    )
                })?;
                let token = url
                    .query_pairs()
                    .find(|(name, _)| name == "after")
                    .ok_or_else(|| {
                        Failure::BadRequest("a projection is read ?after={token}".into())
                    })?
                    .1;
                let token = credential(&token)?;
                let answer = self
                    .client
                    .projected_if(name, &token, |read| {
                        let streams: Vec<_> = match read {
                            ProjectionRead::Ask(streams) => {
                                streams.iter().map(|(stream, _)| stream.clone()).collect()
                            }
                            ProjectionRead::Overflowed => Vec::new(),
                        };
                        hook(&req, name, &streams)
                    })
                    .await?;
                let status = if answer.caught_up { 200 } else { 202 };
                json_response(&answer, status).map_err(|e| Failure::BadRequest(e.to_string()))
            }
            (Method::Post, ["_gesta", "projection", name, "stopped"]) if self.admin => {
                let query = |key: &str| {
                    url.query_pairs().find(|(k, _)| k == key).map(|(_, v)| v.into_owned())
                };
                let stream = query("stream")
                    .and_then(|stream| StreamId::parse(&stream))
                    .ok_or_else(|| Failure::BadRequest("stream must be {aggregate}/{id}".into()))?;
                let resume = match query("action").as_deref() {
                    Some("replay") => Resume::Replay,
                    Some("skip") => Resume::Skip,
                    _ => return Err(Failure::BadRequest("action must be replay or skip".into())),
                };
                ok(&self.client.resume(name, &stream, resume).await?)
            }
            (Method::Get, ["watch", "view", view, key @ ..]) if !key.is_empty() => {
                let target = Address::view(*view, key.join("/"));
                self.watch(&target, &url, &req).await
            }
            (Method::Get, ["watch", "aggregate", aggregate, id @ ..]) if !id.is_empty() => {
                let target = Address::aggregate(*aggregate, id.join("/"));
                self.watch(&target, &url, &req).await
            }
            (Method::Get, ["_gesta", rest @ ..]) if self.admin => {
                let query = url.query_pairs().into_owned().collect::<Vec<_>>();
                self.admin_route(rest, &query).await
            }
            (Method::Post, ["_gesta", "backfill", kind @ ("view" | "projection"), name])
                if self.admin =>
            {
                let status = self.client.backfill(&format!("{kind}:{name}")).await?;
                json_response(&status, 202).map_err(|e| Failure::BadRequest(e.to_string()))
            }
            (Method::Post, ["_gesta", "rewrite", rewrite]) if self.admin => {
                let run = run_of(&url)?;
                let input = body(&mut req).await?;
                let status = self.client.rewrite_run(rewrite, &run, &input).await?;
                json_response(&status, 202).map_err(|e| Failure::BadRequest(e.to_string()))
            }
            (Method::Post, ["_gesta", "rewrite", rewrite, "close"]) if self.admin => {
                let run = run_of(&url)?;
                let status = self.client.close_rewrite_run(rewrite, &run).await?;
                let code = if status.state == gesta_host::RunState::Closed { 200 } else { 202 };
                json_response(&status, code).map_err(|e| Failure::BadRequest(e.to_string()))
            }
            (Method::Post, ["_gesta", "reveal"]) if self.admin => {
                let request: RevealRequest = serde_json::from_value(body(&mut req).await?)
                    .map_err(|e| Failure::BadRequest(format!("body: {e}")))?;
                ok(&RevealResponse { revealed: self.client.reveal(&request.sealed).await? })
            }
            (Method::Post, ["_gesta", "rewrite", aggregate, id @ .., rewrite])
                if self.admin && !id.is_empty() =>
            {
                let input = body(&mut req).await?;
                self.rewrite(&req, aggregate, &id.join("/"), rewrite, input).await
            }
            (Method::Post, ["_gesta", "delete", aggregate, id @ ..])
                if self.admin && !id.is_empty() =>
            {
                self.rewrite(&req, aggregate, &id.join("/"), DELETE_REWRITE, Json::Null).await
            }
            (Method::Post, ["_gesta", "compact", aggregate, id @ ..])
                if self.admin && !id.is_empty() =>
            {
                let target = Address::aggregate(*aggregate, id.join("/"));
                ok(&self.client.compact_history(&target).await?)
            }
            (Method::Post, ["_gesta", "forget", subject]) if self.admin => {
                self.client.forget(subject).await?;
                ok(&serde_json::json!({}))
            }
            (Method::Post, ["_gesta", "vault", "rotate", "start"]) if self.admin => {
                let start = bounded_body(&mut req, 1024).await?;
                ok(&self.client.vault_admin(&crate::protocol::VaultAdmin::Start(start)).await?)
            }
            (Method::Post, ["_gesta", "vault", "bootstrap"]) if self.admin => {
                let page = bounded_body(&mut req, 16 * 1024).await?;
                ok(&self.client.vault_admin(&crate::protocol::VaultAdmin::Bootstrap(page)).await?)
            }
            (Method::Post, ["_gesta", "touch"]) if self.admin => {
                let ids: TouchRequest = serde_json::from_value(body(&mut req).await?)
                    .map_err(|e| Failure::BadRequest(format!("body: {e}")))?;
                ok(&self.client.touch(&ids.ids).await?)
            }
            (method, _) => Err(Failure::NotFound(format!("no route {method:?} {}", url.path()))),
        }
    }

    /// Pass a watch's upgrade through to its object, with the query read and checked here. The
    /// object is sent the mode read here, never the client's query, so the hooks judge the
    /// watch the object serves.
    async fn watch(&self, target: &Address, url: &Url, req: &Request) -> Result<Response, Failure> {
        let query = |name: &str| {
            url.query_pairs().find(|(key, _)| key == name).map(|(_, value)| value.into_owned())
        };
        let bad = |error: String| Failure::BadRequest(error);
        let mode = match query("mode") {
            Some(mode) => mode.parse::<Mode>().map_err(|e| bad(e.to_string()))?,
            None => Mode::State,
        };
        self.allow_watch(target, mode, req)?;
        if !upgrades(req) {
            return Err(Failure::UpgradeRequired);
        }
        let cursor = query("cursor").map(|cursor| cursor.parse::<Cursor>());
        let cursor = cursor.transpose().map_err(|e| bad(e.to_string()))?;
        let after = query("after").as_deref().map(credential).transpose()?;
        Ok(self.client.watch(target, mode, cursor, after.as_ref(), req).await?)
    }

    /// Ask the hook that gates `target`'s watch in `mode`: an aggregate's in either mode
    /// ([`Router::watch_aggregates`]), a view key's events ([`Router::watch_view_events`]). A
    /// view key's state watch shows what a read shows, and needs none.
    fn allow_watch(&self, target: &Address, mode: Mode, req: &Request) -> Result<(), Failure> {
        let (hook, what, setter) = match (target.kind, mode) {
            (ObjectKind::View, Mode::State) => return Ok(()),
            (ObjectKind::View, Mode::Events) => {
                (&self.watch_view_events, "view events watches", "Router::watch_view_events")
            }
            (ObjectKind::Aggregate, _) => {
                (&self.watch_aggregates, "aggregate watches", "Router::watch_aggregates")
            }
            // Only views and aggregates have watch routes: anything else is refused, never let
            // through without a hook.
            (kind, _) => {
                return Err(Failure::NotFound(format!("a {} cannot be watched", kind.tag())));
            }
        };
        let hook = hook
            .as_ref()
            .ok_or_else(|| Failure::NotFound(format!("{what} are not enabled ({setter})")))?;
        if hook(req, &target.name, &target.key) {
            Ok(())
        } else {
            let events = if mode == Mode::Events { " events" } else { "" };
            Err(Failure::Forbidden(format!("cannot watch {}/{}{events}", target.name, target.key)))
        }
    }

    /// Ask [`Router::rewrites`]'s hook whether the request may run `rewrite` on aggregate
    /// `aggregate`'s instance `id`.
    fn allow_rewrite(
        &self,
        req: &Request,
        aggregate: &str,
        id: &str,
        rewrite: &str,
    ) -> Result<(), Failure> {
        let hook = self.rewrites.as_ref().ok_or_else(|| {
            Failure::NotFound("rewrites are not enabled (Router::rewrites)".into())
        })?;
        match hook(req, aggregate, id, rewrite) {
            true => Ok(()),
            false => Err(Failure::Forbidden(format!("cannot run {rewrite} on {aggregate}/{id}"))),
        }
    }

    /// Send a rewrite of `aggregate`'s instance `id`, its id the request's `Idempotency-Key`.
    async fn rewrite(
        &self,
        req: &Request,
        aggregate: &str,
        id: &str,
        rewrite: &str,
        input: Json,
    ) -> Result<Response, Failure> {
        let key = req.headers().get(IDEMPOTENCY_KEY).ok().flatten();
        let key =
            key.ok_or_else(|| Failure::BadRequest(format!("missing {IDEMPOTENCY_KEY} header")))?;
        let request = RewriteRequest { rewrite: rewrite.to_string(), input, id: key };
        let target = Address::aggregate(aggregate, id);
        rewrite_outcome(&self.client.rewrite_history(&target, &request).await?)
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
    /// (required), correlation, original credential and the router's context.
    fn meta(&self, req: &Request) -> Result<SendMeta, Failure> {
        let header = |name: &str| req.headers().get(name).ok().flatten();
        let command_id = header(IDEMPOTENCY_KEY)
            .ok_or_else(|| Failure::BadRequest(format!("missing {IDEMPOTENCY_KEY} header")))?;
        let correlation_id = header(CORRELATION_ID).unwrap_or_else(|| command_id.clone());
        let after = req
            .headers()
            .get(AFTER)
            .map_err(|_| ClientError::from(gesta_host::HostError::InvalidToken))?
            .unwrap_or_default();
        Ok(SendMeta {
            command_id,
            correlation_id,
            context: self.context.clone(),
            after,
            ..SendMeta::default()
        })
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
            ["vault", "rotate", "status"] => {
                let status = self.client.vault_admin(&crate::protocol::VaultAdmin::Status).await?;
                let response = ok(&status)?;
                response
                    .headers()
                    .set("cache-control", "no-store")
                    .map_err(|e| Failure::BadGateway(e.to_string()))?;
                Ok(response)
            }
            ["projection", name] => ok(&self.client.projection_status(name).await?),
            ["backfill", kind @ ("view" | "projection"), name] => {
                ok(&self.client.backfill_status(&format!("{kind}:{name}")).await?)
            }
            ["rewrite", rewrite] => {
                let run = query.iter().find(|(k, _)| k == "run").map(|(_, v)| v.clone());
                let run = run.ok_or_else(|| Failure::BadRequest(RUN_NEEDED.into()))?;
                ok(&self.client.rewrite_run_status(rewrite, &run).await?)
            }
            ["compact", aggregate, id @ ..] if !id.is_empty() => {
                let target = Address::aggregate(*aggregate, id.join("/"));
                ok(&self.client.compaction_status(&target).await?)
            }
            ["hot", view, key @ ..] if !key.is_empty() => {
                ok(&self.client.hot_status(&Address::view(*view, key.join("/"))).await?)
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

/// Two maximum-length credentials, plus room for JSON delimiters, field names and whitespace.
const MAX_MERGE_BODY: usize = 2 * gesta_host::MAX_TOKEN_LEN + 128;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MergeRequest {
    left: String,
    right: String,
}

#[derive(Serialize)]
struct Merged {
    token: String,
}

fn credential(text: &str) -> Result<Token, Failure> {
    Token::credential(text)
        .map_err(|_| ClientError::from(gesta_host::HostError::InvalidToken).into())
}

/// Bound the bytes read even if the caller omits Content-Length. Do not echo input on errors.
async fn bounded_body<T: serde::de::DeserializeOwned>(
    req: &mut Request,
    limit: usize,
) -> Result<T, Failure> {
    let invalid = || Failure::BadRequest("invalid JSON body".into());
    let mut stream = req.stream().map_err(|_| invalid())?;
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| invalid())?;
        if chunk.len() > limit - bytes.len() {
            return Err(Failure::BadRequest(format!("body exceeds {limit} bytes")));
        }
        if bytes.is_empty() {
            bytes = chunk;
        } else {
            bytes.extend_from_slice(&chunk);
        }
    }
    serde_json::from_slice(&bytes).map_err(|_| invalid())
}

/// The body of `POST /_gesta/touch`.
#[derive(Deserialize)]
struct TouchRequest {
    ids: Vec<String>,
}

fn ok(value: &impl Serialize) -> Result<Response, Failure> {
    json_response(value, 200).map_err(|e| Failure::BadRequest(e.to_string()))
}

/// The request body as JSON; an empty body is `null` (unit commands).
const RUN_NEEDED: &str = "a rewrite run is named by ?run=";

/// The `run` a rewrite run's route names in its query.
fn run_of(url: &Url) -> Result<String, Failure> {
    url.query_pairs()
        .find(|(k, _)| k == "run")
        .map(|(_, v)| v.into_owned())
        .ok_or_else(|| Failure::BadRequest(RUN_NEEDED.into()))
}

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
