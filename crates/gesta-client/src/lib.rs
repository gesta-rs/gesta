//! # gesta-client
//!
//! A native client for a model a Worker serves through `gesta_cloudflare::Router`: the
//! [`Domain`] calls over HTTP, so [`DomainExt`]'s typed calls work against a deployment as they do
//! in memory, and the admin routes (`Router::admin`) for tests and operators.
//!
//! ```no_run
//! # async fn example() -> Result<(), gesta_client::Error> {
//! use gesta_client::{DomainExt, Http};
//! # use gesta_core::{Aggregate, Command, Cx, Event, Handles};
//! # #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)] struct Opened;
//! # impl Event for Opened { fn kind(&self) -> &'static str { "Opened" } }
//! # #[derive(Debug, serde::Serialize, serde::Deserialize)] struct Open;
//! # impl Command for Open { const NAME: &'static str = "Open"; type Reply = (); type Rejection = String; }
//! # struct Account;
//! # impl Aggregate for Account { const NAME: &'static str = "Account"; type State = (); type Event = Opened;
//! #     fn initial() {} fn evolve(_: &mut (), _: &Opened) {} }
//! # impl Handles<Open> for Account {
//! #     fn decide(_: &(), _: &Open, _: &Cx<'_>) -> Result<Vec<Opened>, String> { Ok(vec![Opened]) }
//! #     fn reply(_: &(), _: &[Opened]) {} }
//! let bank = Http::new("https://bank.example.workers.dev").bearer("access key");
//! let sent = bank.send::<Account, Open>("acc-1", &Open, "open-acc-1").await?;
//! # Ok(()) }
//! ```
//!
//! | call | route |
//! |---|---|
//! | [`Domain::command`] | `POST /cmd/{aggregate}/{id}/{command}`, with `Idempotency-Key`, `X-Correlation-Id` and, for a command sent after a token, `Gesta-After` |
//! | [`Domain::decision`] | `POST /decide/{decision}`, with the same headers as a command |
//! | [`Domain::merge_tokens`] | `POST /_gesta/tokens/merge`, `{"left":"…","right":"…"}` |
//! | [`Domain::read`] | `GET /view/{view}/{key}` for a view key; `GET /_gesta/read/{kind}/{name}/{key}` (admin) for anything else |
//! | [`Domain::read_after`] | `GET /view/{view}/{key}?after={token}`: `200` caught up, `202` not |
//! | [`Domain::projected`] | `GET /projection/{name}?after={token}`: `200` caught up, `202` not |
//! | [`Http::projection_status`] | `GET /_gesta/projection/{name}` (admin) |
//! | [`Http::replay`], [`Http::skip`] | `POST /_gesta/projection/{name}/stopped?stream={stream}&action=replay\|skip` (admin) |
//! | [`Domain::reveal`] | `POST /_gesta/reveal` (admin), `{"sealed": [...]}` |
//! | [`Http::read_revealed`] | `GET /view/{view}/{key}?reveal=1`, where the Worker allows it |
//! | [`Domain::forget`] | `POST /_gesta/forget/{subject}` (admin) |
//! | [`Domain::compact_history`], [`Http::compaction_status`] | `POST` and `GET /_gesta/compact/{aggregate}/{id}` (admin) |
//! | [`Http::hot_status`] | `GET /_gesta/hot/{view}/{key}` (admin) |
//! | [`Http::rewrite_run`], [`Http::rewrite_run_status`] | `POST` and `GET /_gesta/rewrite/{rewrite}?run={run}` (admin) |
//! | [`Http::close_rewrite_run`] | `POST /_gesta/rewrite/{rewrite}/close?run={run}` (admin) |
//!
//! Ids and keys are percent-encoded as path segments. A command's context cannot be sent: the
//! Worker's `Router` sets it from the request's credentials.
//!
//! Only the Worker verifies and signs consistency tokens. This client forwards each token
//! unchanged. Repeated `after` calls merge through the Worker before sending the command.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

use std::time::Duration;

use gesta_core::{Address, DELETE_REWRITE, Json, ObjectKind, SendMeta, StoredEvent, StreamId};
pub use gesta_host::{
    CaughtUp, CodecError, Domain, DomainError, DomainExt, LaneChange, LaneStatus, Outage,
    ProjectionStatus, RevealError, Revealed, RewriteReceipt, RewriteResponse, RunState, RunStatus,
    SagaState, SendCommand, SendDecision, SendRewrite, Sent, Token, Versioned,
    follow::{HotStatus, PartStatus},
    watch::{Cursor, Frame, Mode, Watch, WatchExt, Watcher, WatcherExt},
};
pub use watch::HttpWatcher;

mod watch;
use gesta_host::{
    CommandRequest, CommandResponse, Compacted, CompactionStatus, DeadLetter, DecideRequest,
    ReadAfter, RevealRequest, RevealResponse, RewriteRequest, Snapshot, Touched, reveal,
};
use reqwest::{Method, header::HeaderValue};
use serde::de::DeserializeOwned;

/// Header carrying a command's idempotency key (the command id).
pub const IDEMPOTENCY_KEY: &str = "idempotency-key";
/// Header carrying a command's correlation id.
pub const CORRELATION_ID: &str = "x-correlation-id";
/// Header carrying the token a command is sent after.
pub const AFTER: &str = "gesta-after";

/// A Worker's model, over HTTP.
#[derive(Debug, Clone)]
pub struct Http {
    base: String,
    client: reqwest::Client,
    authorization: Option<String>,
    #[cfg(feature = "telemetry")]
    trace_origin: Option<reqwest::Url>,
    #[cfg(feature = "telemetry")]
    timeout: Duration,
}

/// Why an [`Http`] call failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// The Worker answered with an error status, and the error from its body (the whole body if
    /// it is not the router's error JSON).
    #[error("{status}: {error}")]
    Status { status: u16, error: String, retryable: bool, defer: Option<u64> },
    /// No answer (refused, timed out, cut off), or a success whose body is not what the route
    /// sends.
    #[error("{0}")]
    Transport(String),
    #[error(transparent)]
    Codec(#[from] CodecError),
    /// Refused before sending: a request HTTP cannot carry.
    #[error("{0}")]
    Request(String),
}

impl DomainError for Error {
    /// The answer's status; `0` for no answer; `400` for a request refused before sending;
    /// `500` for a codec error.
    fn status(&self) -> u16 {
        match self {
            Error::Status { status, .. } => *status,
            Error::Transport(_) => 0,
            Error::Request(_) => 400,
            Error::Codec(_) => 500,
        }
    }

    /// The Worker's say for an answer; true for no answer.
    fn retryable(&self) -> bool {
        match self {
            Error::Status { retryable, .. } => *retryable,
            Error::Transport(_) => true,
            Error::Request(_) | Error::Codec(_) => false,
        }
    }

    fn defer(&self) -> Option<u64> {
        match self {
            Error::Status { defer, .. } => *defer,
            _ => None,
        }
    }
}

/// An answer: its status and body.
struct Answer {
    status: u16,
    text: String,
}

impl Http {
    /// A client for the Worker at `url` (`https://…` or `http://127.0.0.1:8788`). Calls time out
    /// after 60 s.
    pub fn new(url: impl Into<String>) -> Self {
        let url: String = url.into();
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            base: url.trim_end_matches('/').to_string(),
            client,
            authorization: None,
            #[cfg(feature = "telemetry")]
            trace_origin: None,
            #[cfg(feature = "telemetry")]
            timeout: Duration::from_secs(60),
        }
    }

    /// Send `Authorization: Bearer {key}` with every call.
    pub fn bearer(mut self, key: impl AsRef<str>) -> Self {
        self.authorization = Some(format!("Bearer {}", key.as_ref()));
        self
    }

    /// Give up on a call after `timeout`. A read after a token waits inside the Worker for up
    /// to its `GESTA_READ_WAIT_MS`: keep this longer.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        let builder = reqwest::Client::builder().timeout(timeout);
        #[cfg(feature = "telemetry")]
        let builder = if self.trace_origin.is_some() {
            builder.redirect(reqwest::redirect::Policy::none())
        } else {
            builder
        };
        if let Ok(client) = builder.build() {
            self.client = client;
            #[cfg(feature = "telemetry")]
            {
                self.timeout = timeout;
            }
        }
        self
    }

    /// Trace HTTP calls and inject the client span's W3C `traceparent` only for this
    /// exact trusted origin (scheme, host and effective port). No redirects, baggage or
    /// WebSocket propagation. Requires an application tracing bridge for injection.
    #[cfg(feature = "telemetry")]
    pub fn trace_to(mut self, origin: &str) -> Result<Self, Error> {
        let invalid = || Error::Request("expected a trusted HTTP(S) origin".into());
        let url = reqwest::Url::parse(origin).map_err(|_| invalid())?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(invalid());
        }
        self.client = reqwest::Client::builder()
            .timeout(self.timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| Error::Request("could not configure traced HTTP client".into()))?;
        self.trace_origin = Some(url);
        Ok(self)
    }

    /// The base URL calls go to.
    pub fn url(&self) -> &str {
        &self.base
    }

    /// `GET path` (from the base URL), answered `200` with JSON.
    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, Error> {
        let answer = self.call(Method::GET, path, &[], None).await?;
        expect(answer, &[200], path)
    }

    /// `POST path` with a JSON body, answered with one of `ok` and JSON.
    pub async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &Json,
        ok: &[u16],
    ) -> Result<T, Error> {
        let answer = self.call(Method::POST, path, &[], Some(body.to_string())).await?;
        expect(answer, ok, path)
    }

    /// A view key's state with each sealed value replaced by what it holds, or by its
    /// `forgotten` form: `GET /view/{view}/{key}?reveal=1`. The Worker answers it only with
    /// `Router::reveal_views`, and only when its hook allows the request (`403` otherwise).
    pub async fn read_revealed(&self, target: &Address) -> Result<Snapshot, Error> {
        if target.kind != ObjectKind::View {
            return Err(Error::Request(format!("{target} is not a view key")));
        }
        let (name, key) = (segment(&target.name), segment(&target.key));
        self.get(&format!("/view/{name}/{key}?reveal=1")).await
    }

    // -----------------------------------------------------------------------------------------
    // Admin routes

    /// The model's manifest.
    pub async fn manifest(&self) -> Result<Json, Error> {
        self.get("/_gesta/manifest").await
    }

    /// Messages `target` gave up delivering, oldest first.
    pub async fn dead_letters(&self, target: &Address) -> Result<Vec<DeadLetter>, Error> {
        self.get(&format!("/_gesta/dead/{}", object_path(target))).await
    }

    /// Messages waiting in `target`'s outbox.
    pub async fn pending(&self, target: &Address) -> Result<u64, Error> {
        let answer: Json = self.get(&format!("/_gesta/pending/{}", object_path(target))).await?;
        number(&answer, "pending")
    }

    /// Bytes of storage `target` uses.
    pub async fn storage(&self, target: &Address) -> Result<u64, Error> {
        let answer: Json = self.get(&format!("/_gesta/storage/{}", object_path(target))).await?;
        number(&answer, "bytes")
    }

    /// `stream`'s history after `after`, at most `limit` events, archived segments first.
    pub async fn events(
        &self,
        stream: &StreamId,
        after: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, Error> {
        let path = format!(
            "/_gesta/events/{}/{}?after={after}&limit={limit}",
            segment(&stream.aggregate),
            segment(&stream.id)
        );
        self.get(&path).await
    }

    /// Start the backfill run of `target` (`view:{Name}` or `projection:{Name}`), or another
    /// round over a complete one.
    pub async fn backfill(&self, target: &str) -> Result<RunStatus, Error> {
        self.post(&run_path(target)?, &Json::Null, &[202]).await
    }

    /// Where the backfill run of `target` stands.
    pub async fn backfill_status(&self, target: &str) -> Result<RunStatus, Error> {
        self.get(&run_path(target)?).await
    }

    /// View key `target`'s relays, and what its partitions last reported to it.
    pub async fn hot_status(&self, target: &Address) -> Result<HotStatus, Error> {
        if target.kind != ObjectKind::View {
            return Err(Error::Request(format!("{target} is not a view key")));
        }
        self.get(&format!("/_gesta/hot/{}/{}", segment(&target.name), segment(&target.key))).await
    }

    /// How the compaction of aggregate instance `target` stands.
    pub async fn compaction_status(&self, target: &Address) -> Result<CompactionStatus, Error> {
        self.get(&compact_path(target)?).await
    }

    /// Start rewrite run `run` of rewrite `rewrite` with `input`:
    /// `POST /_gesta/rewrite/{rewrite}?run={run}`, answered `202` with the run's status. Begun
    /// again with its input, it changes nothing, even after close. Use a new run id to repeat
    /// the rewrite. A run name outside 1 to 64 of `[a-z0-9-]` is refused before anything is sent.
    pub async fn rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<RunStatus, Error> {
        self.post(&rewrite_run_path(rewrite, run, "")?, input, &[202]).await
    }

    /// Where rewrite run `run` of rewrite `rewrite` stands.
    pub async fn rewrite_run_status(&self, rewrite: &str, run: &str) -> Result<RunStatus, Error> {
        self.get(&rewrite_run_path(rewrite, run, "")?).await
    }

    /// Remove a completed rewrite run's input from the directory. Safe to repeat without input:
    /// `202` while closing, `200` once closed, `409` before the rewrite pass finishes. The
    /// status keeps the pass's counts and failures. Once closed, newly listed instances miss
    /// this run. Work already queued can still reach an instance.
    pub async fn close_rewrite_run(&self, rewrite: &str, run: &str) -> Result<RunStatus, Error> {
        gesta_core::check_name(rewrite).map_err(|e| Error::Request(format!("rewrite name {e}")))?;
        let path = rewrite_run_path(rewrite, run, "/close")?;
        let answer = self.call(Method::POST, &path, &[], None).await?;
        expect(answer, &[200, 202], &path)
    }

    /// Status reports for projection `name`. `lanes` lists up to 1,000 stopped lanes and open
    /// breakers combined. `unavailable` counts sustained outages. `outages` lists up to 1,000
    /// of them separately. Both lists are oldest first. Reports arrive asynchronously.
    /// An idle lane cannot detect an outage.
    pub async fn projection_status(&self, name: &str) -> Result<ProjectionStatus, Error> {
        self.get(&format!("/_gesta/projection/{}", segment(name))).await
    }

    /// Give the entry `stream`'s lane to handler projection `name` stopped behind fresh
    /// attempts. `409` when the lane is not stopped.
    pub async fn replay(&self, name: &str, stream: &StreamId) -> Result<LaneChange, Error> {
        self.resume(name, stream, "replay").await
    }

    /// Drop the entry `stream`'s lane to handler projection `name` stopped behind, and carry on
    /// with the next. Its dead letter stays. `409` when the lane is not stopped.
    pub async fn skip(&self, name: &str, stream: &StreamId) -> Result<LaneChange, Error> {
        self.resume(name, stream, "skip").await
    }

    async fn resume(
        &self,
        name: &str,
        stream: &StreamId,
        action: &str,
    ) -> Result<LaneChange, Error> {
        let path = format!(
            "/_gesta/projection/{}/stopped?stream={}&action={action}",
            segment(name),
            segment(&stream.to_string())
        );
        self.post(&path, &Json::Null, &[200]).await
    }

    /// Wake objects by their Durable Object ids, at most 100.
    pub async fn touch(&self, ids: &[String]) -> Result<Touched, Error> {
        self.post("/_gesta/touch", &serde_json::json!({ "ids": ids }), &[200]).await
    }

    // -----------------------------------------------------------------------------------------

    async fn call(
        &self,
        method: Method,
        path: &str,
        headers: &[(&'static str, &str)],
        body: Option<String>,
    ) -> Result<Answer, Error> {
        let url = format!("{}{path}", self.base);
        let mut request = self.client.request(method.clone(), &url);
        if let Some(authorization) = &self.authorization {
            request = request.header("authorization", header(authorization)?);
        }
        for (name, value) in headers {
            request = request.header(*name, header(value)?);
        }
        if let Some(body) = body {
            request = request.header("content-type", "application/json").body(body);
        }
        let transport = |error: reqwest::Error| {
            Error::Transport(format!("{method} {}: {}", error_path(path), error.without_url()))
        };
        let send = |request: reqwest::RequestBuilder| async move {
            let response = request.send().await.map_err(transport)?;
            let status = response.status().as_u16();
            let text = response.text().await.map_err(transport)?;
            Ok(Answer { status, text })
        };
        #[cfg(feature = "telemetry")]
        if let Some(origin) = &self.trace_origin {
            use opentelemetry::trace::TraceContextExt;
            use tracing::Instrument;
            use tracing_opentelemetry::OpenTelemetrySpanExt;
            let span = tracing::info_span!(target: "gesta", "gesta.http.client", otel.kind = "client",
                http.response.status_code = tracing::field::Empty);
            if reqwest::Url::parse(&url).is_ok_and(|url| url.origin() == origin.origin()) {
                let context = span.context();
                let current = context.span();
                let parent = current.span_context();
                if parent.is_valid() {
                    let value = format!(
                        "00-{}-{}-{:02x}",
                        parent.trace_id(),
                        parent.span_id(),
                        u8::from(parent.is_sampled())
                    );
                    request = request.header("traceparent", value);
                }
            }
            let answer = send(request).instrument(span.clone()).await?;
            span.record("http.response.status_code", answer.status);
            return Ok(answer);
        }
        send(request).await
    }
}

impl Http {
    /// A command or decision to `path`, with its meta as the Router reads it from headers.
    async fn send_command(
        &self,
        path: &str,
        meta: &SendMeta,
        payload: &Json,
    ) -> Result<CommandResponse, Error> {
        if meta.hlc != 0 || !meta.marks.is_empty() {
            return Err(Error::Request(gesta_host::HostError::InvalidToken.to_string()));
        }
        let mut headers = Vec::with_capacity(3);
        headers.push((IDEMPOTENCY_KEY, meta.command_id.as_str()));
        if !meta.correlation_id.is_empty() {
            headers.push((CORRELATION_ID, meta.correlation_id.as_str()));
        }
        if !meta.after.is_empty() {
            check_transport(&meta.after)?;
            headers.push((AFTER, meta.after.as_str()));
        }
        let answer = self.call(Method::POST, path, &headers, Some(payload.to_string())).await?;
        if answer.status == 200 {
            return expect(answer, &[200], path);
        }
        // 409 is a reused command id (a command response) or a version conflict (an error).
        if matches!(answer.status, 409 | 422)
            && let Ok(response) = serde_json::from_str::<CommandResponse>(&answer.text)
        {
            return Ok(response);
        }
        Err(failed(answer, path))
    }
}

impl Domain for Http {
    type Error = Error;

    async fn command(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, Error> {
        if target.kind != ObjectKind::Aggregate {
            return Err(Error::Request(format!("{target} is not an aggregate")));
        }
        if !request.meta.context.is_empty() {
            return Err(Error::Request(
                "a command's context cannot be sent over HTTP: the Worker's Router sets it".into(),
            ));
        }
        let path = format!(
            "/cmd/{}/{}/{}",
            segment(&target.name),
            segment(&target.key),
            segment(&request.command)
        );
        self.send_command(&path, &request.meta, &request.payload).await
    }

    async fn merge_tokens(&self, left: &Token, right: &Token) -> Result<Token, Error> {
        #[derive(serde::Serialize)]
        struct Pair {
            left: String,
            right: String,
        }
        #[derive(serde::Deserialize)]
        struct Merged {
            token: String,
        }

        let path = "/_gesta/tokens/merge";
        let pair = Pair { left: left.encode(), right: right.encode() };
        let body = serde_json::to_string(&pair).map_err(|e| Error::Request(e.to_string()))?;
        let answer = self.call(Method::POST, path, &[], Some(body)).await?;
        let merged: Merged = expect(answer, &[200], path)?;
        Token::decode(&merged.token)
            .map_err(|_| Error::Transport("invalid token in merge response".into()))
    }

    /// `POST /decide/{decision}`, answered as a command is.
    async fn decision(&self, request: &DecideRequest) -> Result<CommandResponse, Error> {
        if !request.meta.context.is_empty() {
            return Err(Error::Request(
                "a decision's context cannot be sent over HTTP: the Worker's Router sets it".into(),
            ));
        }
        let path = format!("/decide/{}", segment(&request.decision));
        self.send_command(&path, &request.meta, &request.payload).await
    }

    async fn read(&self, target: &Address) -> Result<Snapshot, Error> {
        match target.kind {
            ObjectKind::View => {
                self.get(&format!("/view/{}/{}", segment(&target.name), segment(&target.key))).await
            }
            _ => self.get(&format!("/_gesta/read/{}", object_path(target))).await,
        }
    }

    async fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, Error> {
        if target.kind != ObjectKind::View {
            return Err(Error::Request(format!("{target} is not a view key")));
        }
        let path = format!(
            "/view/{}/{}?after={}",
            segment(&target.name),
            segment(&target.key),
            query_token(token)?
        );
        let answer = self.call(Method::GET, &path, &[], None).await?;
        let caught_up = answer.status == 200;
        let snapshot = expect(answer, &[200, 202], &path)?;
        Ok(ReadAfter { snapshot, caught_up })
    }

    async fn projected(&self, projection: &str, token: &Token) -> Result<CaughtUp, Error> {
        let path = format!("/projection/{}?after={}", segment(projection), query_token(token)?);
        let answer = self.call(Method::GET, &path, &[], None).await?;
        expect(answer, &[200, 202], &path)
    }

    async fn reveal(&self, sealed: &[Json]) -> Result<Vec<reveal::Answer>, Error> {
        let request = RevealRequest { sealed: sealed.to_vec() };
        let body = serde_json::to_value(&request).map_err(|e| Error::Request(e.to_string()))?;
        let answer: RevealResponse = self.post("/_gesta/reveal", &body, &[200]).await?;
        Ok(answer.revealed)
    }

    async fn forget(&self, subject: &str) -> Result<(), Error> {
        gesta_core::sealed::check_subject(subject).map_err(|e| Error::Request(e.to_string()))?;
        let path = format!("/_gesta/forget/{}", segment(subject));
        let _: Json = self.post(&path, &Json::Object(Default::default()), &[200]).await?;
        Ok(())
    }

    /// `POST /rewrite/{aggregate}/{id}/{rewrite}` with the input as its body, or
    /// `POST /delete/{aggregate}/{id}`, the rewrite's id as `Idempotency-Key`: routes a Router
    /// serves only with `Router::rewrites`. Answered `200` done, `202` still running, `422`
    /// failed, `409` id reused.
    async fn rewrite_history(
        &self,
        target: &Address,
        request: &RewriteRequest,
    ) -> Result<RewriteResponse, Error> {
        if target.kind != ObjectKind::Aggregate {
            return Err(Error::Request(format!("{target} is not an aggregate")));
        }
        let at = format!("{}/{}", segment(&target.name), segment(&target.key));
        let (path, body) = match request.rewrite.as_str() {
            DELETE_REWRITE => (format!("/delete/{at}"), None),
            rewrite => {
                (format!("/rewrite/{at}/{}", segment(rewrite)), Some(request.input.to_string()))
            }
        };
        let headers = [(IDEMPOTENCY_KEY, request.id.as_str())];
        let answer = self.call(Method::POST, &path, &headers, body).await?;
        if matches!(answer.status, 200 | 202) {
            return expect(answer, &[200, 202], &path);
        }
        if matches!(answer.status, 409 | 422)
            && let Ok(response) = serde_json::from_str::<RewriteResponse>(&answer.text)
        {
            return Ok(response);
        }
        Err(failed(answer, &path))
    }

    /// `POST /_gesta/compact/{aggregate}/{id}` (admin).
    async fn compact_history(&self, target: &Address) -> Result<Compacted, Error> {
        self.post(&compact_path(target)?, &Json::Object(Default::default()), &[200]).await
    }
}

/// An aggregate instance's compaction route.
fn compact_path(target: &Address) -> Result<String, Error> {
    if target.kind != ObjectKind::Aggregate {
        return Err(Error::Request(format!("{target} is not an aggregate")));
    }
    Ok(format!("/_gesta/compact/{}/{}", segment(&target.name), segment(&target.key)))
}

/// An opaque credential must survive a URL or header verbatim. In particular, a fragment,
/// a second query parameter or trimmed whitespace must not turn one into an empty dependency.
fn check_transport(text: &str) -> Result<(), Error> {
    if text.len() > gesta_host::MAX_TOKEN_LEN
        || !text.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        return Err(Error::Request(gesta_host::HostError::InvalidToken.to_string()));
    }
    Ok(())
}

fn query_token(token: &Token) -> Result<String, Error> {
    let text = token.encode();
    check_transport(&text)?;
    Ok(text)
}

fn header(value: &str) -> Result<HeaderValue, Error> {
    HeaderValue::from_str(value).map_err(|_| Error::Request("not a valid header value".into()))
}

fn error_path(path: &str) -> String {
    match path.split_once('?') {
        Some((base, query)) if query.contains("after=") => shorten(base),
        _ => shorten(path),
    }
}

/// The body of an answer with one of `ok`, as JSON; any other status is an error.
fn expect<T: DeserializeOwned>(answer: Answer, ok: &[u16], path: &str) -> Result<T, Error> {
    if !ok.contains(&answer.status) {
        return Err(failed(answer, path));
    }
    serde_json::from_str(&answer.text)
        .map_err(|e| Error::Transport(format!("{}: {} {e}", error_path(path), answer.status)))
}

/// An error answer: the router's error JSON (`{error, retryable, defer}`), or the whole body.
fn failed(answer: Answer, path: &str) -> Error {
    let body: Option<Json> = serde_json::from_str(&answer.text).ok();
    let field = |name: &str| body.as_ref().and_then(|body| body.get(name)).cloned();
    let error =
        field("error").and_then(|error| error.as_str().map(str::to_string)).unwrap_or(answer.text);
    Error::Status {
        status: answer.status,
        error: format!("{}: {error}", error_path(path)),
        retryable: field("retryable").and_then(|r| r.as_bool()).unwrap_or(false),
        defer: field("defer").and_then(|d| d.as_u64()),
    }
}

fn number(answer: &Json, field: &str) -> Result<u64, Error> {
    answer
        .get(field)
        .and_then(Json::as_u64)
        .ok_or_else(|| Error::Transport(format!("no {field} in {answer}")))
}

/// `view:Name` as the admin routes spell it: `/_gesta/backfill/view/Name`.
fn run_path(target: &str) -> Result<String, Error> {
    match target.split_once(':') {
        Some((kind @ ("view" | "projection"), name)) => {
            Ok(format!("/_gesta/backfill/{kind}/{}", segment(name)))
        }
        _ => Err(Error::Request(format!("{target} is not view:Name or projection:Name"))),
    }
}

/// A rewrite run's route, with an optional action before the query.
fn rewrite_run_path(rewrite: &str, run: &str, action: &str) -> Result<String, Error> {
    gesta_core::check_run(run).map_err(|e| Error::Request(e.to_string()))?;
    Ok(format!("/_gesta/rewrite/{}{action}?run={run}", segment(rewrite)))
}

fn object_path(target: &Address) -> String {
    format!("{}/{}/{}", target.kind.tag(), segment(&target.name), segment(&target.key))
}

/// Percent-encodes everything but unreserved characters: ids may contain `/`.
pub fn segment(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(char::from(byte))
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// `text`, cut to 120 characters: some ids are a kilobyte long.
fn shorten(text: &str) -> String {
    match text.char_indices().nth(120) {
        Some((at, _)) => format!("{}…", text.get(..at).unwrap_or(text)),
        None => text.to_string(),
    }
}
