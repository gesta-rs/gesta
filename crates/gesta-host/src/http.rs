//! Route matching and request policy shared by HTTP platforms. A hook always receives the
//! original platform request. Only the URL, selected headers and bounded body cross this boundary.
use crate::{
    CaughtUp, CommandRequest, CommandResponse, CompactionStatus, DeadLetter, DecideRequest, Domain,
    DomainError, HostError, LaneChange, ProjectionRead, ProjectionStatus, Resume, RevealRequest,
    RevealResponse, RewriteRequest, RewriteResponse, RunStatus, Snapshot, Token, Touched,
    follow::HotStatus,
    reveal,
    watch::{Cursor, Mode},
};
use gesta_core::{
    Address, Context, DELETE_REWRITE, Json, Model, ObjectKind, SendMeta, StoredEvent, StreamId,
};
use serde::{Deserialize, Serialize};
pub use url::Url;
/// Header carrying a command's idempotency key. Required: a resend must reuse it.
pub const IDEMPOTENCY_KEY: &str = "idempotency-key";
/// Optional header tying a command to the work that caused it; defaults to the command id.
pub const CORRELATION_ID: &str = "x-correlation-id";
/// Optional request header: a signed consistency token from an earlier receipt or merge. The
/// command's or decision's events follow its stamp and inherit its view and projection marks.
/// An invalid token answers `400` before any object is contacted.
pub const AFTER: &str = "gesta-after";

#[derive(Serialize, Deserialize)]
pub enum VaultAdmin {
    Start(crate::rotation::Start),
    Status,
    Bootstrap(Bootstrap),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bootstrap {
    pub model: String,
    pub namespace: String,
    pub ids: Vec<String>,
    /// Manifest entries are known holders. Namespace listings also include non-holders.
    #[serde(default)]
    pub authoritative: bool,
    /// A separate attestation after the operator has imported the entire inventory.
    #[serde(default)]
    pub verify: bool,
}

/// The body of every non-2xx response, from objects and from the front.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    pub error: String,
    /// Whether sending the same request again could succeed.
    pub retryable: bool,
    /// "Not yet": retry after this many ms ([`crate::HostError::defer`]); also sent as
    /// `Retry-After`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defer: Option<u64>,
}

/// Limit for ordinary JSON inputs. Token merge and vault requests use smaller bounds.
pub const MAX_BODY: usize = 8 * 1024 * 1024;

/// No body reader can trust Content-Length. Check every chunk before extending the buffer.
pub struct Input<'a> {
    output: Option<&'a mut Vec<u8>>,
    limit: usize,
    used: usize,
}

impl Input<'_> {
    pub fn push(&mut self, chunk: &[u8]) -> Result<(), Failure> {
        if chunk.len() > self.limit - self.used {
            return Err(Failure::BadRequest(format!("body exceeds {} bytes", self.limit)));
        }
        self.used += chunk.len();
        if let Some(output) = &mut self.output {
            output.extend_from_slice(chunk);
        }
        Ok(())
    }
}

/// The only methods with routes. Preserve the others' names in 404 answers.
pub enum Method {
    Get,
    Post,
    Other(String),
}
impl std::fmt::Display for Method {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Get => "Get",
            Self::Post => "Post",
            Self::Other(name) => name,
        })
    }
}

/// Transport access and the operations beyond the public Domain API.
#[allow(async_fn_in_trait)]
pub trait Adapter: Domain {
    type Request;
    type Upgrade;
    type Output;
    fn respond(response: Response<Self::Upgrade>) -> Self::Output;
    fn model(&self) -> &Model;
    fn method(req: &Self::Request) -> Method;
    fn url(req: &Self::Request) -> Result<Url, Failure>;
    fn header(req: &Self::Request, name: &str) -> Result<Option<String>, Failure>;
    async fn collect(req: &mut Self::Request, input: &mut Input<'_>) -> Result<(), Failure>;
    async fn bytes(req: &mut Self::Request, limit: usize) -> Result<Vec<u8>, Failure> {
        let mut bytes = Vec::new();
        Self::collect(req, &mut Input { output: Some(&mut bytes), limit, used: 0 }).await?;
        Ok(bytes)
    }
    /// A mutation with no JSON input must still reject an oversized upload before committing.
    async fn discard(req: &mut Self::Request) -> Result<(), Failure> {
        Self::collect(req, &mut Input { output: None, limit: MAX_BODY, used: 0 }).await
    }
    async fn upgrade(
        &self,
        req: &mut Self::Request,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Self::Upgrade, Failure>;
    async fn backfill(&self, target: &str) -> Result<RunStatus, Self::Error>;
    async fn backfill_status(&self, target: &str) -> Result<RunStatus, Self::Error>;
    async fn rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<RunStatus, Self::Error>;
    async fn rewrite_run_status(&self, rewrite: &str, run: &str) -> Result<RunStatus, Self::Error>;
    async fn close_rewrite_run(&self, rewrite: &str, run: &str) -> Result<RunStatus, Self::Error>;
    async fn vault_admin(&self, request: &VaultAdmin) -> Result<Json, Self::Error>;
    async fn projection_status(&self, name: &str) -> Result<ProjectionStatus, Self::Error>;
    async fn resume(
        &self,
        name: &str,
        stream: &StreamId,
        resume: Resume,
    ) -> Result<LaneChange, Self::Error>;
    async fn touch(&self, ids: &[String]) -> Result<Touched, Self::Error>;
    async fn hot_status(&self, target: &Address) -> Result<HotStatus, Self::Error>;
    async fn compaction_status(&self, target: &Address) -> Result<CompactionStatus, Self::Error>;
    async fn events(
        &self,
        stream: &StreamId,
        after: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, Self::Error>;
    async fn dead_letters(&self, target: &Address) -> Result<Vec<DeadLetter>, Self::Error>;
    async fn storage(&self, target: &Address) -> Result<u64, Self::Error>;
    async fn pending(&self, target: &Address) -> Result<u64, Self::Error>;
    async fn projected_if(
        &self,
        projection: &str,
        token: &Token,
        allow: impl FnOnce(&ProjectionRead) -> bool,
    ) -> Result<CaughtUp, Self::Error>;
}

/// A checked upgrade (possibly refused downstream) or a JSON answer.
pub enum Response<W> {
    Upgrade(W),
    Json(Reply),
}

pub struct Reply {
    pub status: u16,
    pub bytes: Vec<u8>,
    pub retry_after: Option<u64>,
    pub no_store: bool,
}
impl Reply {
    pub fn json(status: u16, value: &impl Serialize) -> Result<Self, Failure> {
        let bytes = serde_json::to_vec(value).map_err(|e| Failure::BadRequest(e.to_string()))?;
        Ok(Self { status, bytes, retry_after: None, no_store: false })
    }
    pub fn error(status: u16, error: String, retryable: bool, defer: Option<u64>) -> Self {
        let body = ErrorBody { error, retryable, defer };
        // ErrorBody contains only strings, booleans and integers.
        let bytes = serde_json::to_vec(&body)
            .unwrap_or_else(|_| br#"{"error":"encoding failure","retryable":false}"#.to_vec());
        Self { status, bytes, retry_after: defer.map(|ms| ms.div_ceil(1000)), no_store: false }
    }
}

#[derive(Debug)]
pub enum Failure {
    Client { status: u16, body: ErrorBody },
    BadRequest(String),
    Forbidden(String),
    NotFound(String),
    BadGateway(String),
    UpgradeRequired,
}
impl<E: DomainError> From<E> for Failure {
    fn from(error: E) -> Self {
        Self::Client {
            status: error.status(),
            body: ErrorBody {
                error: error.to_string(),
                retryable: error.retryable(),
                defer: error.defer(),
            },
        }
    }
}
impl Failure {
    pub fn reply(self) -> Reply {
        match self {
            Self::Client { status, body } => {
                Reply::error(status, body.error, body.retryable, body.defer)
            }
            Self::BadRequest(error) => Reply::error(400, error, false, None),
            Self::Forbidden(error) => Reply::error(403, error, false, None),
            Self::NotFound(error) => Reply::error(404, error, false, None),
            Self::BadGateway(error) => Reply::error(502, error, true, None),
            Self::UpgradeRequired => {
                Reply::error(426, "a watch needs a websocket upgrade".into(), false, None)
            }
        }
    }
}

fn json_response<W>(value: &impl Serialize, status: u16) -> Result<Response<W>, Failure> {
    Reply::json(status, value).map(Response::Json)
}
fn ok<W>(value: &impl Serialize) -> Result<Response<W>, Failure> {
    json_response(value, 200)
}
pub struct Router<'a, A: Adapter> {
    client: &'a A,
    admin: bool,
    context: Context,
    reveal_views: Option<Hook<'a, A::Request>>,
    watch_aggregates: Option<Hook<'a, A::Request>>,
    watch_view_events: Option<Hook<'a, A::Request>>,
    rewrites: Option<RewriteHook<'a, A::Request>>,
    projection_reads: Option<ProjectionHook<'a, A::Request>>,
}

/// Whether a request may read projection `projection` after a token naming `streams`
/// ([`Router::projection_reads`]).
type ProjectionHook<'a, Request> = Box<dyn Fn(&Request, &str, &[StreamId]) -> bool + 'a>;

/// Whether a request may rewrite aggregate `aggregate`'s instance `id` with rewrite `rewrite`,
/// `$delete` for a delete ([`Router::rewrites`]).
type RewriteHook<'a, Request> = Box<dyn Fn(&Request, &str, &str, &str) -> bool + 'a>;

/// A rewrite's outcome: `200` done, `202` still running, `422` failed, `409` id reused.
fn rewrite_outcome<W>(response: &RewriteResponse) -> Result<Response<W>, Failure> {
    let status = match response {
        RewriteResponse::Done { .. } => 200,
        RewriteResponse::Accepted { .. } => 202,
        RewriteResponse::Failed { .. } => 422,
        RewriteResponse::RewriteIdReused { .. } => 409,
    };
    json_response(response, status)
}

/// A command's or decision's outcome: `200` accepted, `422` rejected, `409` id reused.
fn outcome<W>(response: &CommandResponse) -> Result<Response<W>, Failure> {
    let status = match response {
        CommandResponse::Accepted { .. } => 200,
        CommandResponse::Rejected { .. } => 422,
        CommandResponse::CommandIdReused { .. } => 409,
    };
    json_response(response, status)
}

/// Whether a request may read view `view`'s key `key` revealed ([`Router::reveal_views`]),
/// watch aggregate `aggregate`'s instance `id` ([`Router::watch_aggregates`]), or watch the
/// events view `view`'s key `key` applied ([`Router::watch_view_events`]).
type Hook<'a, Request> = Box<dyn Fn(&Request, &str, &str) -> bool + 'a>;

impl<'a, A: Adapter> Router<'a, A> {
    pub fn new(client: &'a A) -> Self {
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
    /// [`crate::MAX_PROJECTED_STREAMS`]. A signature does not grant access. Allow only
    /// callers entitled to know whether each lane is behind, stopped or dead-lettered an event.
    pub fn projection_reads(
        mut self,
        hook: impl Fn(&A::Request, &str, &[StreamId]) -> bool + 'a,
    ) -> Self {
        self.projection_reads = Some(Box::new(hook));
        self
    }

    /// Serve `POST /rewrite/{aggregate}/{id}/{rewrite}` and `POST /delete/{aggregate}/{id}` to
    /// requests `hook(request, aggregate, id, rewrite)` allows (`rewrite` is `$delete` for a
    /// delete), and `403` to the rest. Without it, both routes answer `404`. A rewrite changes
    /// stored history for good, and a delete removes it: allow only callers entitled to that.
    pub fn rewrites(mut self, hook: impl Fn(&A::Request, &str, &str, &str) -> bool + 'a) -> Self {
        self.rewrites = Some(Box::new(hook));
        self
    }

    /// Answer `GET /view/{view}/{key}?reveal=1` with each sealed value in the state revealed,
    /// when `hook(request, view, key)` allows it: the app's authorization. Each distinct subject
    /// in the state costs one call to its holder.
    pub fn reveal_views(mut self, hook: impl Fn(&A::Request, &str, &str) -> bool + 'a) -> Self {
        self.reveal_views = Some(Box::new(hook));
        self
    }

    /// Serve `GET /watch/aggregate/{aggregate}/{id}` to requests `hook(request, aggregate, id)`
    /// allows, and `403` to the rest. Without it, the route answers `404`. An aggregate's watch
    /// shows every event it stores: allow only callers entitled to the whole stream.
    pub fn watch_aggregates(mut self, hook: impl Fn(&A::Request, &str, &str) -> bool + 'a) -> Self {
        self.watch_aggregates = Some(Box::new(hook));
        self
    }

    /// Serve `GET /watch/view/{view}/{key}?mode=events` to requests `hook(request, view, key)`
    /// allows, and `403` to the rest. Without it, an events watch of a view answers `404`; a
    /// state watch needs no hook, since it shows what a read shows. A key's inbox holds the
    /// events of every source that feeds it, unfolded: for a view keyed by its source, the
    /// source's whole stream. Allow only callers entitled to those events.
    pub fn watch_view_events(
        mut self,
        hook: impl Fn(&A::Request, &str, &str) -> bool + 'a,
    ) -> Self {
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

    pub async fn serve(&self, req: A::Request) -> A::Output {
        A::respond(self.route(req).await.unwrap_or_else(|e| Response::Json(e.reply())))
    }
    async fn route(&self, mut req: A::Request) -> Result<Response<A::Upgrade>, Failure> {
        let url = A::url(&req)?;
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
        let method = A::method(&req);
        match (method, segments.as_slice()) {
            (Method::Post, ["_gesta", "tokens", "merge"]) => {
                let pair: MergeRequest = bounded_body::<A, _>(&mut req, MAX_MERGE_BODY).await?;
                let left = credential(&pair.left)?;
                let right = credential(&pair.right)?;
                let token = self.client.merge_tokens(&left, &right).await?;
                ok(&Merged { token: token.encode() })
            }
            (Method::Post, ["cmd", aggregate, id @ .., command]) if !id.is_empty() => {
                let payload = body::<A>(&mut req).await?;
                let request = CommandRequest {
                    command: command.to_string(),
                    payload,
                    meta: self.meta(&req)?,
                };
                let target = Address::aggregate(*aggregate, id.join("/"));
                outcome(&self.client.command(&target, &request).await?)
            }
            (Method::Post, ["decide", decision]) => {
                let payload = body::<A>(&mut req).await?;
                let meta = self.meta(&req)?;
                let request = DecideRequest { decision: decision.to_string(), payload, meta };
                outcome(&self.client.decision(&request).await?)
            }
            (Method::Post, ["rewrite", aggregate, id @ .., rewrite]) if !id.is_empty() => {
                let id = id.join("/");
                self.allow_rewrite(&req, aggregate, &id, rewrite)?;
                let input = body::<A>(&mut req).await?;
                self.rewrite(&req, aggregate, &id, rewrite, input).await
            }
            (Method::Post, ["delete", aggregate, id @ ..]) if !id.is_empty() => {
                let id = id.join("/");
                self.allow_rewrite(&req, aggregate, &id, DELETE_REWRITE)?;
                A::discard(&mut req).await?;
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
                json_response(&snapshot, status)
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
                json_response(&answer, status)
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
                A::discard(&mut req).await?;
                ok(&self.client.resume(name, &stream, resume).await?)
            }
            (Method::Get, ["watch", "view", view, key @ ..]) if !key.is_empty() => {
                let target = Address::view(*view, key.join("/"));
                self.watch(&target, &url, &mut req).await
            }
            (Method::Get, ["watch", "aggregate", aggregate, id @ ..]) if !id.is_empty() => {
                let target = Address::aggregate(*aggregate, id.join("/"));
                self.watch(&target, &url, &mut req).await
            }
            (Method::Get, ["_gesta", rest @ ..]) if self.admin => {
                let query = url.query_pairs().into_owned().collect::<Vec<_>>();
                self.admin_route(rest, &query).await
            }
            (Method::Post, ["_gesta", "backfill", kind @ ("view" | "projection"), name])
                if self.admin =>
            {
                let status = self.client.backfill(&format!("{kind}:{name}")).await?;
                json_response(&status, 202)
            }
            (Method::Post, ["_gesta", "rewrite", rewrite]) if self.admin => {
                let run = run_of(&url)?;
                let input = body::<A>(&mut req).await?;
                let status = self.client.rewrite_run(rewrite, &run, &input).await?;
                json_response(&status, 202)
            }
            (Method::Post, ["_gesta", "rewrite", rewrite, "close"]) if self.admin => {
                let run = run_of(&url)?;
                A::discard(&mut req).await?;
                let status = self.client.close_rewrite_run(rewrite, &run).await?;
                let code = if status.state == crate::RunState::Closed { 200 } else { 202 };
                json_response(&status, code)
            }
            (Method::Post, ["_gesta", "reveal"]) if self.admin => {
                let request: RevealRequest = serde_json::from_value(body::<A>(&mut req).await?)
                    .map_err(|e| Failure::BadRequest(format!("body: {e}")))?;
                ok(&RevealResponse { revealed: self.client.reveal(&request.sealed).await? })
            }
            (Method::Post, ["_gesta", "rewrite", aggregate, id @ .., rewrite])
                if self.admin && !id.is_empty() =>
            {
                let input = body::<A>(&mut req).await?;
                self.rewrite(&req, aggregate, &id.join("/"), rewrite, input).await
            }
            (Method::Post, ["_gesta", "delete", aggregate, id @ ..])
                if self.admin && !id.is_empty() =>
            {
                A::discard(&mut req).await?;
                self.rewrite(&req, aggregate, &id.join("/"), DELETE_REWRITE, Json::Null).await
            }
            (Method::Post, ["_gesta", "compact", aggregate, id @ ..])
                if self.admin && !id.is_empty() =>
            {
                let target = Address::aggregate(*aggregate, id.join("/"));
                A::discard(&mut req).await?;
                ok(&self.client.compact_history(&target).await?)
            }
            (Method::Post, ["_gesta", "forget", subject]) if self.admin => {
                A::discard(&mut req).await?;
                self.client.forget(subject).await?;
                ok(&serde_json::json!({}))
            }
            (Method::Post, ["_gesta", "vault", "rotate", "start"]) if self.admin => {
                let start = bounded_body::<A, _>(&mut req, 1024).await?;
                ok(&self.client.vault_admin(&VaultAdmin::Start(start)).await?)
            }
            (Method::Post, ["_gesta", "vault", "bootstrap"]) if self.admin => {
                let page = bounded_body::<A, _>(&mut req, 16 * 1024).await?;
                ok(&self.client.vault_admin(&VaultAdmin::Bootstrap(page)).await?)
            }
            (Method::Post, ["_gesta", "touch"]) if self.admin => {
                let ids: TouchRequest = serde_json::from_value(body::<A>(&mut req).await?)
                    .map_err(|e| Failure::BadRequest(format!("body: {e}")))?;
                ok(&self.client.touch(&ids.ids).await?)
            }
            (method, _) => Err(Failure::NotFound(format!("no route {method} {}", url.path()))),
        }
    }

    /// Pass only checked parameters to the adapter so hooks judge the watch actually served.
    async fn watch(
        &self,
        target: &Address,
        url: &Url,
        req: &mut A::Request,
    ) -> Result<Response<A::Upgrade>, Failure> {
        let query = |name: &str| {
            url.query_pairs().find(|(key, _)| key == name).map(|(_, value)| value.into_owned())
        };
        let bad = |error: String| Failure::BadRequest(error);
        let mode = match query("mode") {
            Some(mode) => mode.parse::<Mode>().map_err(|e| bad(e.to_string()))?,
            None => Mode::State,
        };
        self.allow_watch(target, mode, req)?;
        if !A::header(req, "upgrade")?.is_some_and(|value| value.eq_ignore_ascii_case("websocket"))
        {
            return Err(Failure::UpgradeRequired);
        }
        let cursor = query("cursor").map(|cursor| cursor.parse::<Cursor>());
        let cursor = cursor.transpose().map_err(|e| bad(e.to_string()))?;
        let after = query("after").as_deref().map(credential).transpose()?;
        self.client.upgrade(req, target, mode, cursor, after.as_ref()).await.map(Response::Upgrade)
    }

    /// Ask the hook that gates `target`'s watch in `mode`: an aggregate's in either mode
    /// ([`Router::watch_aggregates`]), a view key's events ([`Router::watch_view_events`]). A
    /// view key's state watch shows what a read shows, and needs none.
    fn allow_watch(&self, target: &Address, mode: Mode, req: &A::Request) -> Result<(), Failure> {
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
        req: &A::Request,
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
        req: &A::Request,
        aggregate: &str,
        id: &str,
        rewrite: &str,
        input: Json,
    ) -> Result<Response<A::Upgrade>, Failure> {
        let key = A::header(req, IDEMPOTENCY_KEY)?;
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
    fn meta(&self, req: &A::Request) -> Result<SendMeta, Failure> {
        let header = |name: &str| A::header(req, name);
        let command_id = header(IDEMPOTENCY_KEY)?
            .ok_or_else(|| Failure::BadRequest(format!("missing {IDEMPOTENCY_KEY} header")))?;
        let correlation_id = header(CORRELATION_ID)?.unwrap_or_else(|| command_id.clone());
        let after = header(AFTER).map_err(|_| HostError::InvalidToken)?.unwrap_or_default();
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
    ) -> Result<Response<A::Upgrade>, Failure> {
        let number = |name: &str, default: u64| -> Result<u64, Failure> {
            match query.iter().find(|(k, _)| k == name) {
                None => Ok(default),
                Some((_, v)) => v.parse().map_err(|_| Failure::BadRequest(format!("bad {name}"))),
            }
        };
        match rest {
            ["manifest"] => ok(&self.client.model().manifest()),
            ["vault", "rotate", "status"] => {
                let status = self.client.vault_admin(&VaultAdmin::Status).await?;
                let mut response = Reply::json(200, &status)?;
                response.no_store = true;
                Ok(Response::Json(response))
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
const MAX_MERGE_BODY: usize = 2 * crate::MAX_TOKEN_LEN + 128;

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
    Token::credential(text).map_err(|_| HostError::InvalidToken.into())
}

/// Bound the bytes read even if the caller omits Content-Length. Do not echo input on errors.
async fn bounded_body<A: Adapter, T: serde::de::DeserializeOwned>(
    req: &mut A::Request,
    limit: usize,
) -> Result<T, Failure> {
    let invalid = || Failure::BadRequest("invalid JSON body".into());
    let bytes = A::bytes(req, limit).await?;
    serde_json::from_slice(&bytes).map_err(|_| invalid())
}

/// The body of `POST /_gesta/touch`.
#[derive(Deserialize)]
struct TouchRequest {
    ids: Vec<String>,
}

const RUN_NEEDED: &str = "a rewrite run is named by ?run=";

/// The `run` a rewrite run's route names in its query.
fn run_of(url: &Url) -> Result<String, Failure> {
    url.query_pairs()
        .find(|(k, _)| k == "run")
        .map(|(_, v)| v.into_owned())
        .ok_or_else(|| Failure::BadRequest(RUN_NEEDED.into()))
}

async fn body<A: Adapter>(req: &mut A::Request) -> Result<Json, Failure> {
    let bytes = A::bytes(req, MAX_BODY).await?;
    let text =
        std::str::from_utf8(&bytes).map_err(|_| Failure::BadRequest("invalid JSON body".into()))?;
    if text.trim().is_empty() {
        return Ok(Json::Null);
    }
    serde_json::from_str(text).map_err(|e| Failure::BadRequest(format!("body is not JSON: {e}")))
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
    use super::{Failure, Input, percent_decode};
    #[test]
    fn streamed_limit_counts_all_chunks() {
        let mut bytes = Vec::new();
        for output in [None, Some(&mut bytes)] {
            let mut input = Input { output, limit: 3, used: 0 };
            input.push(b"ab").unwrap();
            input.push(b"c").unwrap();
            assert!(matches!(input.push(b"d"), Err(Failure::BadRequest(_))));
        }
        assert_eq!(bytes, b"abc");
    }
    #[test]
    fn deferred_errors_round_up_to_seconds_but_keep_millis_in_json() {
        let reply = super::Reply::error(503, "held".into(), true, Some(1001));
        assert_eq!(reply.retry_after, Some(2));
        assert_eq!(
            serde_json::from_slice::<super::ErrorBody>(&reply.bytes).unwrap().defer,
            Some(1001)
        );
    }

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
