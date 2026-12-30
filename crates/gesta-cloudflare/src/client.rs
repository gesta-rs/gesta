use std::{sync::Arc, time::Duration};

use gesta_core::{
    Address, CommandIdError, Json, Model, ObjectKind, ObjectNameTooLong, SendMeta, StoredEvent,
    StreamId, check_command_id,
};
use gesta_host::{
    CaughtUp, CodecError, CommandRequest, CommandResponse, Compacted, CompactionStatus, DeadLetter,
    DecideRequest, Domain, DomainError, HostError, LaneChange, Limits, Projected, ProjectionRead,
    ProjectionStatus, ReadAfter, Resume, RevealError, RewriteRequest, RewriteResponse, RunStatus,
    Snapshot, Token, TokenKeys, Touched, decision,
    follow::HotStatus,
    reveal::{self, Answer},
    watch::{Cursor, Mode},
};
use serde::de::DeserializeOwned;
use worker::{
    Env, Method, ObjectNamespace, Request, Response, Stub, js_sys, wasm_bindgen::JsValue,
};

use crate::{
    CallError, Config, ModelFn, load_model,
    models::install_panic_hook,
    protocol::{
        self, MAX_TOUCH_IDS, Pending, RecordRequest, RevealBoxes, Storage, TouchAnswer, call,
    },
};

#[cfg(feature = "local-observe")]
use gesta_host::observe::{Declared, Operation, Outcome};

// Keep `?` and early returns inside the measured call. The ordinary build runs the original
// block directly, without an extra future, model lookup or clock read.
macro_rules! serving {
    ($op:ident, $target:expr, $classify:expr, $work:block $(,)?) => {{
        #[cfg(not(feature = "local-observe"))]
        {
            $work
        }
        #[cfg(feature = "local-observe")]
        {
            let scope = crate::observe::operation(Operation::$op, $target);
            let result: Result<_, ClientError> = async { $work }.await;
            scope.finish(($classify)(&result));
            result
        }
    }};
}

#[cfg(feature = "local-observe")]
fn failed(error: &ClientError) -> Outcome {
    match error.status() {
        409 => Outcome::Conflict,
        400..=499 => Outcome::Invalid,
        503 | 507 => Outcome::Unavailable,
        _ => Outcome::Failed,
    }
}

#[cfg(feature = "local-observe")]
fn submitted(result: &Result<CommandResponse, ClientError>) -> Outcome {
    result.as_ref().map_or_else(failed, Outcome::command)
}

/// Reaches a model's objects from a Worker (the front, or any other Worker with the binding).
///
/// Every call is raced against a timeout, so a hung object (see the panic notes in the crate docs)
/// costs the caller a 503, never a hung request.
pub struct Client {
    model: Arc<Model>,
    namespace: ObjectNamespace,
    tokens: TokenKeys,
    timeout: Duration,
    read_wait: Duration,
    limits: Limits,
}

/// Why a [`Client`] call failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClientError {
    #[error("{0}")]
    Model(String),
    #[error("binding {0}")]
    Binding(String),
    #[error("{0} is not part of this model")]
    UnknownObject(String),
    #[error(transparent)]
    InvalidCommandId(#[from] CommandIdError),
    /// The id or key makes an object name no Durable Object can carry
    /// ([`gesta_core::MAX_OBJECT_NAME_LEN`]): refused before reaching one.
    #[error(transparent)]
    ObjectNameTooLong(#[from] ObjectNameTooLong),
    #[error(transparent)]
    Call(#[from] CallError),
    #[error("cannot encode {0}")]
    Encode(String),
    #[error("cannot decode {0}")]
    Decode(String),
    #[error("not an object id: {0}")]
    BadId(String),
    #[error("too many {what}: at most {limit}")]
    TooMany { what: &'static str, limit: usize },
    #[error(transparent)]
    Sealed(#[from] gesta_core::SealedError),
    #[error("the model has no vault")]
    NoVault,
    /// Refused before any object was reached, as an object would refuse it: a decision that is
    /// not the model's, a command that does not decode, or too many instances involved.
    #[error("{error}")]
    Refused { status: u16, error: String },
}

impl From<HostError> for ClientError {
    fn from(error: HostError) -> Self {
        ClientError::Refused { status: error.status(), error: error.to_string() }
    }
}

impl From<CodecError> for ClientError {
    fn from(error: CodecError) -> Self {
        match error {
            CodecError::Encode(what) => ClientError::Encode(what),
            CodecError::Decode(what) => ClientError::Decode(what),
        }
    }
}

impl DomainError for ClientError {
    fn status(&self) -> u16 {
        ClientError::status(self)
    }

    fn retryable(&self) -> bool {
        ClientError::retryable(self)
    }

    fn defer(&self) -> Option<u64> {
        ClientError::defer(self)
    }
}

impl ClientError {
    /// The status the front answers with.
    pub fn status(&self) -> u16 {
        match self {
            ClientError::UnknownObject(_) => 404,
            ClientError::InvalidCommandId(_)
            | ClientError::ObjectNameTooLong(_)
            | ClientError::BadId(_)
            | ClientError::TooMany { .. }
            | ClientError::Sealed(_)
            | ClientError::NoVault => 400,
            ClientError::Call(error) => error.status(),
            ClientError::Refused { status, .. } => *status,
            ClientError::Model(_)
            | ClientError::Binding(_)
            | ClientError::Encode(_)
            | ClientError::Decode(_) => 500,
        }
    }

    pub fn retryable(&self) -> bool {
        matches!(self, ClientError::Call(error) if error.retryable())
    }

    /// The object said "not yet": retry after this many ms ([`CallError::defer`]).
    pub fn defer(&self) -> Option<u64> {
        match self {
            ClientError::Call(error) => error.defer(),
            _ => None,
        }
    }
}

/// A missing optional binding is distinct from one bound to something other than secret text.
fn signing_secret(env: &Env, name: &str) -> Result<Option<String>, ClientError> {
    let invalid = || ClientError::Binding(format!("{name} must be a Worker secret"));
    let value = js_sys::Reflect::get(env, &JsValue::from_str(name)).map_err(|_| invalid())?;
    if value.is_undefined() {
        return Ok(None);
    }
    value.as_string().map(Some).ok_or_else(invalid)
}

fn token_keys(active: Option<&str>, older: Option<&str>) -> Result<TokenKeys, ClientError> {
    let active =
        active.ok_or_else(|| ClientError::Binding("GESTA_TOKEN_KEY is required".into()))?;
    let older: Vec<_> = older.into_iter().flat_map(|keys| keys.split(',')).collect();
    TokenKeys::new(active, &older)
        .map_err(|_| ClientError::Binding("invalid GESTA_TOKEN_KEY or GESTA_TOKEN_OLDER".into()))
}

impl Client {
    /// A client for `model`'s objects, through the namespace binding its manifest names.
    ///
    /// `GESTA_TOKEN_KEY` must hold a 32-byte signing key as unpadded base64url. The optional
    /// `GESTA_TOKEN_OLDER` holds comma-separated verification keys in the same format. Set them
    /// as Worker secrets, independent of the vault. Missing, invalid or duplicate keys fail
    /// construction. Use separate keys for each deployment.
    pub fn new(env: &Env, model: ModelFn) -> Result<Self, ClientError> {
        install_panic_hook();
        let model = load_model(model).map_err(ClientError::Model)?;
        let namespace = env
            .durable_object(model.binding())
            .map_err(|e| ClientError::Binding(format!("{}: {e}", model.binding())))?;
        let tokens = token_keys(
            signing_secret(env, "GESTA_TOKEN_KEY")?.as_deref(),
            signing_secret(env, "GESTA_TOKEN_OLDER")?.as_deref(),
        )?;
        let config = Config::from_env(env);
        let (timeout, read_wait, limits) = (config.call_timeout, config.read_wait, config.limits);
        Ok(Self { model, namespace, tokens, timeout, read_wait, limits })
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn model(&self) -> &Arc<Model> {
        &self.model
    }

    // -----------------------------------------------------------------------------------------
    // Untyped (and see the `Domain` impl)

    /// Append already-decided events to a stream (trusted imports). Idempotent by `meta.command_id`.
    /// Never expose this call to clients: imports may supply their own stamp and marks.
    pub async fn record(
        &self,
        stream: &StreamId,
        events: Vec<Json>,
        meta: SendMeta,
    ) -> Result<CommandResponse, ClientError> {
        serving!(Record, Declared::aggregate(&self.model, &stream.aggregate), submitted, {
            check_command_id(&meta.command_id)?;
            let meta = if meta.after.is_empty() {
                meta
            } else {
                self.tokens.admit(self.model.name(), &meta)?
            };
            let stub = self.stub(&Address::aggregate(&stream.aggregate, &stream.id), None)?;
            let request = RecordRequest { events, meta };
            self.submit(
                &stub,
                protocol::RECORD,
                &request,
                #[cfg(feature = "local-observe")]
                None,
            )
            .await
        })
    }

    /// Only object responses carry claims the front can sign, including on a duplicate.
    async fn submit(
        &self,
        stub: &Stub,
        path: &str,
        request: &impl serde::Serialize,
        #[cfg(feature = "local-observe")] decision: Option<&mut Option<Outcome>>,
    ) -> Result<CommandResponse, ClientError> {
        #[cfg(not(feature = "local-observe"))]
        let response = call(stub, Method::Post, path, Some(request), self.timeout).await?;
        #[cfg(feature = "local-observe")]
        let response =
            protocol::exchange(stub, Method::Post, path, Some(request), self.timeout, decision)
                .await?;
        Ok(self.tokens.sign_response(self.model.name(), response)?)
    }

    pub async fn events(
        &self,
        stream: &StreamId,
        after: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, ClientError> {
        let target = Address::aggregate(&stream.aggregate, &stream.id);
        self.get(&target, &format!("{}?after={after}&limit={limit}", protocol::EVENTS)).await
    }

    // -----------------------------------------------------------------------------------------
    // Projections

    /// Status reports for projection `name`. `lanes` lists up to 1,000 stopped lanes and open
    /// breakers combined. `unavailable` counts sustained outages. `outages` lists up to 1,000
    /// of them separately. Both lists are oldest first. Reports arrive asynchronously.
    /// An idle lane cannot detect an outage. `404` for a projection the model lacks.
    pub async fn projection_status(&self, name: &str) -> Result<ProjectionStatus, ClientError> {
        self.check_projection(name)?;
        let snapshot: Snapshot = self.get(&Address::projection(name), protocol::READ).await?;
        Ok(serde_json::from_value(snapshot.state)
            .map_err(|e| CodecError::Decode(format!("projection {name}'s status: {e}")))?)
    }

    /// Replay or skip the entry `stream`'s lane to handler projection `name` stopped behind.
    /// `409` `NotStopped` when the lane is not stopped.
    pub async fn resume(
        &self,
        name: &str,
        stream: &StreamId,
        resume: Resume,
    ) -> Result<LaneChange, ClientError> {
        self.check_projection(name)?;
        let source = Address::aggregate(&stream.aggregate, &stream.id);
        let stub = self.stub(&source, Some(ObjectKind::Aggregate))?;
        let action = match resume {
            Resume::Replay => "replay",
            Resume::Skip => "skip",
        };
        // Projection names are ASCII letters, digits, `_` and `-`: nothing to encode.
        let path = format!("{}?projection={name}&action={action}", protocol::RESUME);
        Ok(call::<(), LaneChange>(&stub, Method::Post, &path, None, self.timeout).await?)
    }

    fn check_projection(&self, name: &str) -> Result<(), ClientError> {
        if self.model.projections().any(|known| known == name) {
            Ok(())
        } else {
            Err(ClientError::UnknownObject(format!("projection {name}")))
        }
    }

    /// Messages `target` gave up delivering, oldest first.
    pub async fn dead_letters(&self, target: &Address) -> Result<Vec<DeadLetter>, ClientError> {
        self.get(target, protocol::DEAD).await
    }

    /// Messages waiting in `target`'s outbox.
    pub async fn pending(&self, target: &Address) -> Result<u64, ClientError> {
        Ok(self.get::<Pending>(target, protocol::PENDING).await?.pending)
    }

    /// Bytes of storage `target` uses (its `databaseSize`), to compare with its storage budget.
    pub async fn storage(&self, target: &Address) -> Result<u64, ClientError> {
        Ok(self.get::<Storage>(target, protocol::STORAGE).await?.bytes)
    }

    // -----------------------------------------------------------------------------------------
    // Watches

    /// Open a watch of `target`, a view key or an aggregate instance, for the client whose
    /// upgrade request is `req`. A state watch of a view with relays
    /// ([`gesta_core::ViewBuilder::relays`]) opens at one of them, picked at random. The object
    /// answers `101` with the socket, or refuses (`400`,
    /// `404`, `426`, `503`); the answer comes back as it is, for the Worker to return. The
    /// [`crate::Router`] serves it at `GET /watch/...`; a Worker with routes of its own calls it
    /// from them, after its own checks.
    pub async fn watch(
        &self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
        req: &Request,
    ) -> Result<Response, ClientError> {
        if !matches!(target.kind, ObjectKind::View | ObjectKind::Aggregate) {
            return Err(HostError::NotWatchable(self.model.object_name(target)).into());
        }
        let after = after.map(|token| self.tokens.verify(self.model.name(), token)).transpose()?;
        let at_target = self.stub(target, None)?;
        // Below 2^32: `Math.random()` is below 1.
        let pick = (js_sys::Math::random() * f64::from(u32::MAX)) as u32;
        let relay = self.model.relay_of(target, pick).filter(|_| mode == Mode::State);
        let stub = match &relay {
            Some(relay) => self.stub(relay, None)?,
            None => at_target,
        };
        let mut path = format!("{}?mode={mode}", protocol::WATCH);
        if let Some(cursor) = cursor {
            path.push_str(&format!("&cursor={cursor}"));
        }
        let mut timeout = self.timeout;
        if let Some(token) = after {
            // Encoded tokens are URL-safe. The object waits up to its read wait.
            path.push_str(&format!("&after={}", token.encode()));
            timeout += self.read_wait;
        }
        if relay.is_some() {
            // The relay's call to the key.
            timeout += self.timeout;
        }
        Ok(protocol::forward(&stub, req, &path, timeout).await?)
    }

    // -----------------------------------------------------------------------------------------
    // Backfill

    /// Start the backfill run of `target` (`view:{Name}` or `projection:{Name}`), or another
    /// round over a complete one. Safe to repeat: a run under way is left as it is. Refused with
    /// `409` if the run has another plan (the model changed what feeds `target`).
    pub async fn backfill(&self, target: &str) -> Result<RunStatus, ClientError> {
        let (run, plan) = self.run(target)?;
        let stub = self.stub(&run, Some(ObjectKind::Run))?;
        Ok(call(&stub, Method::Post, protocol::BEGIN, Some(&plan), self.timeout).await?)
    }

    /// Where the backfill run of `target` stands.
    pub async fn backfill_status(&self, target: &str) -> Result<RunStatus, ClientError> {
        let (run, _) = self.run(target)?;
        self.get(&run, protocol::RUN).await
    }

    // -----------------------------------------------------------------------------------------
    // Rewrite runs

    /// View key `target`'s relays, and what its partitions last reported to it.
    pub async fn hot_status(&self, target: &Address) -> Result<HotStatus, ClientError> {
        let stub = self.stub(target, Some(ObjectKind::View))?;
        Ok(call::<(), _>(&stub, Method::Get, protocol::HOT, None, self.timeout).await?)
    }

    /// How the compaction of aggregate instance `target` stands. Refused with `404` for an
    /// aggregate the model declares no compaction for.
    pub async fn compaction_status(
        &self,
        target: &Address,
    ) -> Result<CompactionStatus, ClientError> {
        let stub = self.compactable(target)?;
        Ok(call::<(), _>(&stub, Method::Get, protocol::COMPACT, None, self.timeout).await?)
    }

    fn compactable(&self, target: &Address) -> Result<Stub, ClientError> {
        let stub = self.stub(target, Some(ObjectKind::Aggregate))?;
        if !self.model.can_compact(&target.name) {
            let error = format!("a compaction of {} is not part of this model", target.name);
            return Err(ClientError::Refused { status: 404, error });
        }
        Ok(stub)
    }

    /// Start rewrite run `run` of rewrite `rewrite` with `input`: one pass down the directory of
    /// the aggregate type it rewrites, each listed instance rewriting its history. Safe to
    /// repeat with the same input, even after close. Use another run id to repeat the rewrite.
    /// Refused with `404` for a rewrite the model lacks (a delete is never a run), `400` for a
    /// run name outside 1 to 64 of `[a-z0-9-]` or input the rewrite cannot read, and `409` for
    /// other input under the same run.
    pub async fn rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<RunStatus, ClientError> {
        let target = gesta_core::rewrite_target(rewrite, run);
        let plan = self
            .model
            .rewrite_plan(rewrite, run, input)
            .map_err(HostError::from)?
            .ok_or_else(|| ClientError::UnknownObject(target.clone()))?;
        let address = Address::run(&target).ok_or(ClientError::UnknownObject(target))?;
        let stub = self.stub(&address, Some(ObjectKind::Run))?;
        Ok(call(&stub, Method::Post, protocol::BEGIN, Some(&plan), self.timeout).await?)
    }

    /// Where rewrite run `run` of rewrite `rewrite` stands.
    pub async fn rewrite_run_status(
        &self,
        rewrite: &str,
        run: &str,
    ) -> Result<RunStatus, ClientError> {
        let address = self.rewrite_run_address(rewrite, run)?;
        self.get(&address, protocol::RUN).await
    }

    /// Close a completed rewrite run, or return its progress if already closing or closed.
    /// Closing removes the directory's input for late listings. It does not cancel queued
    /// rewrites or clear failures. `409` before completion, `400` for a malformed name,
    /// `404` for a rewrite the model lacks.
    pub async fn close_rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
    ) -> Result<RunStatus, ClientError> {
        gesta_core::check_name(rewrite).map_err(|_| HostError::InvalidRewriteName)?;
        let address = self.rewrite_run_address(rewrite, run)?;
        let stub = self.stub(&address, Some(ObjectKind::Run))?;
        Ok(call::<(), RunStatus>(&stub, Method::Post, protocol::CLOSE, None, self.timeout).await?)
    }

    fn rewrite_run_address(&self, rewrite: &str, run: &str) -> Result<Address, ClientError> {
        gesta_core::check_run(run).map_err(HostError::from)?;
        let target = gesta_core::rewrite_target(rewrite, run);
        if self.model.rewrite(rewrite).is_none() {
            return Err(ClientError::UnknownObject(target));
        }
        Address::run(&target).ok_or(ClientError::UnknownObject(target))
    }

    fn run(&self, target: &str) -> Result<(Address, gesta_core::Plan), ClientError> {
        let unknown = || ClientError::UnknownObject(target.to_string());
        let plan = self.model.plan(target).ok_or_else(unknown)?;
        let run = Address::run(target).ok_or_else(unknown)?;
        Ok((run, plan))
    }

    /// `target`'s Durable Object id (as [`Client::touch`] takes it). Computing it creates nothing.
    pub fn id_of(&self, target: &Address) -> Result<String, ClientError> {
        let name = self.model.object_name(target);
        if !self.model.contains(target) || target.key.is_empty() {
            return Err(ClientError::UnknownObject(name));
        }
        self.model.check_object_name(target)?;
        let id =
            self.namespace.id_from_name(&name).map_err(|e| ClientError::Binding(e.to_string()))?;
        Ok(id.to_string())
    }

    /// Only the admin router may forward these requests. A holder id is never a subject name.
    pub(crate) async fn vault_admin(
        &self,
        request: &protocol::VaultAdmin,
    ) -> Result<Json, ClientError> {
        if self.model.vault().is_none() {
            return Err(ClientError::NoVault);
        }
        if let protocol::VaultAdmin::Bootstrap(page) = request
            && page.ids.len() > MAX_TOUCH_IDS
        {
            return Err(ClientError::TooMany { what: "object ids", limit: MAX_TOUCH_IDS });
        }
        let stub = self
            .namespace
            .get_by_name(&protocol::coordinator(self.model.name()))
            .map_err(|e| ClientError::Binding(e.to_string()))?;
        Ok(call(&stub, Method::Post, protocol::VAULT_ADMIN, Some(request), self.timeout).await?)
    }

    /// Wake objects by their Durable Object ids (at most [`MAX_TOUCH_IDS`]): each that exists
    /// upgrades, an aggregate lists itself in the backfill directory and starts any discovery it
    /// needs. An id with no object behind it creates none and counts as missing.
    pub async fn touch(&self, ids: &[String]) -> Result<Touched, ClientError> {
        if ids.len() > MAX_TOUCH_IDS {
            return Err(ClientError::TooMany { what: "object ids", limit: MAX_TOUCH_IDS });
        }
        let mut touched = Touched::default();
        for id in ids {
            let stub = self
                .namespace
                .id_from_string(id)
                .and_then(|id| id.get_stub())
                .map_err(|e| ClientError::BadId(format!("{id}: {e}")))?;
            let answer: TouchAnswer =
                call::<(), _>(&stub, Method::Post, protocol::TOUCH, None, self.timeout).await?;
            if answer.touched {
                touched.touched += 1;
            } else {
                touched.missing += 1;
            }
        }
        Ok(touched)
    }

    async fn get<R: DeserializeOwned>(
        &self,
        target: &Address,
        path: &str,
    ) -> Result<R, ClientError> {
        let stub = self.stub(target, None)?;
        Ok(call::<(), R>(&stub, Method::Get, path, None, self.timeout).await?)
    }

    /// The stub for `target`, refusing addresses the model doesn't define (so junk never
    /// instantiates an object) and ones whose object name is too long for the object to learn it
    /// (the object would answer `400` without knowing which it is).
    fn stub(&self, target: &Address, kind: Option<ObjectKind>) -> Result<Stub, ClientError> {
        let defined = self.model.contains(target);
        let name = self.model.object_name(target);
        if !defined || target.key.is_empty() || kind.is_some_and(|kind| kind != target.kind) {
            return Err(ClientError::UnknownObject(name));
        }
        self.model.check_object_name(target)?;
        self.namespace.get_by_name(&name).map_err(|e| ClientError::Binding(e.to_string()))
    }
}

/// The typed calls come from [`gesta_host::DomainExt`]:
/// `client.send::<Account, Deposit>(id, &deposit, command_id).await`.
impl Domain for Client {
    type Error = ClientError;

    async fn command(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, ClientError> {
        serving!(Command, Declared::target(&self.model, target), submitted, {
            check_command_id(&request.meta.command_id)?;
            let request = self.tokens.command(self.model.name(), request)?;
            let stub = self.stub(target, Some(ObjectKind::Aggregate))?;
            self.submit(
                &stub,
                protocol::COMMAND,
                request.as_ref(),
                #[cfg(feature = "local-observe")]
                None,
            )
            .await
        })
    }

    /// Sent to the primary, the instance the command involves whose object name sorts first,
    /// which drives every attempt.
    async fn decision(&self, request: &DecideRequest) -> Result<CommandResponse, ClientError> {
        #[cfg(feature = "local-observe")]
        let mut class = None;
        serving!(
            Decision,
            Declared::decision(&self.model, &request.decision),
            |result| class.unwrap_or_else(|| submitted(result)),
            {
                check_command_id(&request.meta.command_id)?;
                let request = self.tokens.decision(self.model.name(), request)?;
                let names = decision::involved(&self.model, &self.limits, &request)?;
                let primary = names.first().and_then(|name| self.model.parse_object_name(name));
                let primary =
                    primary.ok_or_else(|| ClientError::UnknownObject(request.decision.clone()))?;
                let stub = self.stub(&primary, Some(ObjectKind::Aggregate))?;
                self.submit(
                    &stub,
                    protocol::DECIDE,
                    request.as_ref(),
                    #[cfg(feature = "local-observe")]
                    Some(&mut class),
                )
                .await
            }
        )
    }

    async fn merge_tokens(&self, left: &Token, right: &Token) -> Result<Token, ClientError> {
        Ok(self.tokens.merge(self.model.name(), left, right)?)
    }

    async fn read(&self, target: &Address) -> Result<Snapshot, ClientError> {
        serving!(
            Read,
            Declared::target(&self.model, target),
            |result: &Result<Snapshot, ClientError>| result
                .as_ref()
                .map_or_else(failed, |_| Outcome::Succeeded),
            { self.get(target, protocol::READ).await }
        )
    }

    async fn projected(&self, projection: &str, token: &Token) -> Result<CaughtUp, ClientError> {
        self.projected_if(projection, token, |_| true).await
    }

    /// Its object waits, up to the configured `GESTA_READ_WAIT_MS`, until it has applied
    /// what the token lists.
    async fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, ClientError> {
        #[cfg(feature = "local-observe")]
        let mut overflow = false;
        serving!(
            ReadAfter,
            Declared::target(&self.model, target),
            |result: &Result<ReadAfter, ClientError>| result
                .as_ref()
                .map_or_else(failed, |answer| Outcome::wait(overflow, answer.caught_up)),
            {
                let token = self.tokens.verify(self.model.name(), token)?;
                #[cfg(feature = "local-observe")]
                {
                    overflow = token.overflowed();
                }
                let stub = self.stub(target, Some(ObjectKind::View))?;
                let wait = self.read_wait;
                // Encoded tokens are URL-safe.
                let path = format!(
                    "{}?after={}&wait={}",
                    protocol::READ,
                    token.encode(),
                    wait.as_millis()
                );
                Ok(call::<(), ReadAfter>(&stub, Method::Get, &path, None, self.timeout + wait)
                    .await?)
            }
        )
    }

    /// Each subject's holder opens its boxes, all holders at once. A holder that cannot be
    /// asked answers [`RevealError::Unavailable`] for its values.
    async fn reveal(&self, sealed: &[Json]) -> Result<Vec<Answer>, ClientError> {
        let plan = reveal::plan(&self.model, sealed);
        let asks = plan.holders().iter().map(|holder| async move {
            let stub = self.stub(&holder.address, None).map_err(|e| e.to_string())?;
            let boxes = RevealBoxes { boxes: holder.boxes.clone() };
            call::<_, Vec<Answer>>(
                &stub,
                Method::Post,
                protocol::REVEAL,
                Some(&boxes),
                self.timeout,
            )
            .await
            .map_err(|e| e.to_string())
        });
        let answers = futures_util::future::join_all(asks).await;
        Ok(plan.finish(answers.into_iter().map(|a| a.map_err(RevealError::Unavailable)).collect()))
    }

    async fn forget(&self, subject: &str) -> Result<(), ClientError> {
        gesta_core::sealed::check_subject(subject)?;
        if self.model.vault().is_none() {
            return Err(ClientError::NoVault);
        }
        let stub = self.stub(&Address::key(subject), Some(ObjectKind::Key))?;
        Ok(call::<(), ()>(&stub, Method::Post, protocol::FORGET, None, self.timeout).await?)
    }

    /// Its object waits, up to the configured `GESTA_READ_WAIT_MS`, while the rewrite runs in
    /// the background. A rewrite the model does not have for the aggregate, or a delete of an
    /// aggregate not declared `.deletable()`, is refused with `404` before any object is reached.
    async fn rewrite_history(
        &self,
        target: &Address,
        request: &RewriteRequest,
    ) -> Result<RewriteResponse, ClientError> {
        check_command_id(&request.id)?;
        let stub = self.stub(target, Some(ObjectKind::Aggregate))?;
        if !self.model.can_rewrite(&target.name, &request.rewrite) {
            let error =
                format!("rewrite {} of {} is not part of this model", request.rewrite, target.name);
            return Err(ClientError::Refused { status: 404, error });
        }
        let wait = self.read_wait;
        let path = format!("{}?wait={}", protocol::REWRITE, wait.as_millis());
        let response = call(&stub, Method::Post, &path, Some(request), self.timeout + wait).await?;
        Ok(self.tokens.sign_rewrite(self.model.name(), response)?)
    }

    /// An aggregate the model declares no compaction for is refused with `404` before any object
    /// is reached.
    async fn compact_history(&self, target: &Address) -> Result<Compacted, ClientError> {
        let stub = self.compactable(target)?;
        Ok(call::<(), _>(&stub, Method::Post, protocol::COMPACT, None, self.timeout).await?)
    }
}

impl Client {
    /// Verify and cap the stream list before the hook sees it. Ask only those streams, in
    /// parallel, once the hook allows the read.
    pub(crate) async fn projected_if(
        &self,
        projection: &str,
        token: &Token,
        allow: impl FnOnce(&ProjectionRead) -> bool,
    ) -> Result<CaughtUp, ClientError> {
        #[cfg(feature = "local-observe")]
        let mut overflow = false;
        serving!(
            Projected,
            Declared::projection(&self.model, projection),
            |result: &Result<CaughtUp, ClientError>| result
                .as_ref()
                .map_or_else(failed, |answer| Outcome::wait(overflow, answer.caught_up)),
            {
                let token = self.tokens.verify(self.model.name(), token)?;
                #[cfg(feature = "local-observe")]
                {
                    overflow = token.overflowed();
                }
                let read = token.projection_read(projection)?;
                if !allow(&read) {
                    return Err(ClientError::Refused {
                        status: 403,
                        error: format!("cannot read projection {projection} after this token"),
                    });
                }
                self.check_projection(projection)?;
                let ProjectionRead::Ask(streams) = read else { return Ok(CaughtUp::default()) };
                let wait = self.read_wait.as_millis();
                let asks = streams.into_iter().map(|(source, seq)| async move {
                    let address = Address::aggregate(&source.aggregate, &source.id);
                    let stub = self.stub(&address, Some(ObjectKind::Aggregate))?;
                    let path = format!(
                        "{}?projection={projection}&seq={seq}&wait={wait}",
                        protocol::PROJECTED
                    );
                    let answer = call::<(), Projected>(
                        &stub,
                        Method::Get,
                        &path,
                        None,
                        self.timeout + self.read_wait,
                    )
                    .await?;
                    Ok::<_, ClientError>((source, answer))
                });
                let answers = futures_util::future::join_all(asks).await;
                Ok(CaughtUp::of(answers.into_iter().collect::<Result<Vec<_>, _>>()?))
            }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::token_keys;

    #[test]
    fn signing_configuration_fails_closed_without_showing_the_keys() {
        let key = "A".repeat(43);
        let duplicate = format!("{key},{key}");
        for (active, older) in [
            (None, None),
            (Some("bad-secret"), None),
            (Some(key.as_str()), Some("bad-secret")),
            (Some(key.as_str()), Some(duplicate.as_str())),
        ] {
            let error = token_keys(active, older).unwrap_err();
            assert_eq!(error.status(), 500);
            assert!(!error.to_string().contains(&key));
            assert!(!error.to_string().contains("bad-secret"));
        }
    }
}
