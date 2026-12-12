use std::{fmt, sync::Arc, time::Duration};

use crucible_core::{
    Address, Aggregate, Command, CommandIdError, Handles, Json, Model, ObjectKind,
    ObjectNameTooLong, SendMeta, StoredEvent, StreamId, View, check_command_id,
};
use crucible_host::{
    CommandRequest, CommandResponse, DeadLetter, ReadAfter, Receipt, RunStatus, Snapshot, Token,
    Touched,
};
use serde::de::DeserializeOwned;
use worker::{Env, Method, ObjectNamespace, Stub};

use crate::{
    CallError, Config, ModelFn, load_model,
    models::install_panic_hook,
    protocol::{self, MAX_TOUCH_IDS, Pending, RecordRequest, Storage, TouchAnswer, call},
};

/// Reaches a model's objects from a Worker (the front, or any other Worker with the binding).
///
/// Every call is raced against a timeout, so a hung object (see the panic notes in the crate docs)
/// costs the caller a 503, never a hung request.
pub struct Client {
    model: Arc<Model>,
    namespace: ObjectNamespace,
    timeout: Duration,
    read_wait: Duration,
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
    /// ([`crucible_core::MAX_OBJECT_NAME_LEN`]): refused before reaching one.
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
}

impl ClientError {
    /// The status the front answers with.
    pub fn status(&self) -> u16 {
        match self {
            ClientError::UnknownObject(_) => 404,
            ClientError::InvalidCommandId(_)
            | ClientError::ObjectNameTooLong(_)
            | ClientError::BadId(_)
            | ClientError::TooMany { .. } => 400,
            ClientError::Call(error) => error.status(),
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

/// A typed command outcome.
pub enum Sent<C: Command> {
    Accepted {
        reply: C::Reply,
        receipt: Receipt,
    },
    Rejected(C::Rejection),
    /// The command id was already used for a different command (or by a different actor).
    CommandIdReused,
}

impl<C: Command> fmt::Debug for Sent<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Sent::Accepted { reply, receipt } => {
                f.debug_struct("Accepted").field("reply", reply).field("receipt", receipt).finish()
            }
            Sent::Rejected(rejection) => f.debug_tuple("Rejected").field(rejection).finish(),
            Sent::CommandIdReused => f.write_str("CommandIdReused"),
        }
    }
}

/// A typed read: state plus the version it reflects.
#[derive(Debug, Clone, PartialEq)]
pub struct Versioned<T> {
    pub version: u64,
    pub state: T,
    /// False only for a read after a token whose wait ran out: the state then lacks some of the
    /// token's events.
    pub caught_up: bool,
}

fn decode<T: DeserializeOwned>(what: &str, value: Json) -> Result<T, ClientError> {
    serde_json::from_value(value).map_err(|e| ClientError::Decode(format!("{what}: {e}")))
}

impl Client {
    /// A client for `model`'s objects, through the namespace binding its manifest names.
    pub fn new(env: &Env, model: ModelFn) -> Result<Self, ClientError> {
        install_panic_hook();
        let model = load_model(model).map_err(ClientError::Model)?;
        let namespace = env
            .durable_object(model.binding())
            .map_err(|e| ClientError::Binding(format!("{}: {e}", model.binding())))?;
        let config = Config::from_env(env);
        Ok(Self { model, namespace, timeout: config.call_timeout, read_wait: config.read_wait })
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn model(&self) -> &Arc<Model> {
        &self.model
    }

    // -----------------------------------------------------------------------------------------
    // Typed

    /// Send `command` to aggregate `A`'s instance `id`.
    pub async fn send<A, C>(
        &self,
        id: &str,
        command: &C,
        meta: SendMeta,
    ) -> Result<Sent<C>, ClientError>
    where
        A: Handles<C>,
        C: Command,
    {
        let payload = serde_json::to_value(command)
            .map_err(|e| ClientError::Encode(format!("{}: {e}", C::NAME)))?;
        let request = CommandRequest { command: C::NAME.to_string(), payload, meta };
        Ok(match self.command(&Address::aggregate(A::NAME, id), &request).await? {
            CommandResponse::Accepted { receipt } => {
                let reply = decode(C::NAME, receipt.reply.clone())?;
                Sent::Accepted { reply, receipt }
            }
            CommandResponse::Rejected { rejection } => Sent::Rejected(decode(C::NAME, rejection)?),
            CommandResponse::CommandIdReused { .. } => Sent::CommandIdReused,
        })
    }

    /// View `V`'s state at `key`.
    pub async fn view<V: View>(&self, key: &str) -> Result<Versioned<V::State>, ClientError> {
        let snapshot = self.read(&Address::view(V::NAME, key)).await?;
        let state = decode(V::NAME, snapshot.state)?;
        Ok(Versioned { version: snapshot.version, state, caught_up: true })
    }

    /// View `V`'s state at `key` once it reflects the commands whose receipts' tokens were merged
    /// into `token` (or after the configured wait, with `caught_up: false`).
    pub async fn view_after<V: View>(
        &self,
        key: &str,
        token: &Token,
    ) -> Result<Versioned<V::State>, ClientError> {
        let read = self.read_after(&Address::view(V::NAME, key), token).await?;
        let state = decode(V::NAME, read.snapshot.state)?;
        Ok(Versioned { version: read.snapshot.version, state, caught_up: read.caught_up })
    }

    /// Aggregate `A`'s state for instance `id`.
    pub async fn state<A: Aggregate>(&self, id: &str) -> Result<Versioned<A::State>, ClientError> {
        let snapshot = self.read(&Address::aggregate(A::NAME, id)).await?;
        let state = decode(A::NAME, snapshot.state)?;
        Ok(Versioned { version: snapshot.version, state, caught_up: true })
    }

    // -----------------------------------------------------------------------------------------
    // Untyped

    pub async fn command(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, ClientError> {
        check_command_id(&request.meta.command_id)?;
        let stub = self.stub(target, Some(ObjectKind::Aggregate))?;
        Ok(call(&stub, Method::Post, protocol::COMMAND, Some(request), self.timeout).await?)
    }

    /// Append already-decided events to a stream (imports). Idempotent by `meta.command_id`.
    pub async fn record(
        &self,
        stream: &StreamId,
        events: Vec<Json>,
        meta: SendMeta,
    ) -> Result<CommandResponse, ClientError> {
        check_command_id(&meta.command_id)?;
        let stub = self.stub(&Address::aggregate(&stream.aggregate, &stream.id), None)?;
        let request = RecordRequest { events, meta };
        Ok(call(&stub, Method::Post, protocol::RECORD, Some(&request), self.timeout).await?)
    }

    pub async fn read(&self, target: &Address) -> Result<Snapshot, ClientError> {
        self.get(target, protocol::READ).await
    }

    /// Read a view key after `token` (see [`Token`]): its object waits, up to the configured
    /// `CRUCIBLE_READ_WAIT_MS`, until it has applied what the token lists.
    pub async fn read_after(
        &self,
        target: &Address,
        token: &Token,
    ) -> Result<ReadAfter, ClientError> {
        let stub = self.stub(target, Some(ObjectKind::View))?;
        let wait = self.read_wait;
        // Encoded tokens are URL-safe.
        let path = format!("{}?after={}&wait={}", protocol::READ, token.encode(), wait.as_millis());
        Ok(call::<(), ReadAfter>(&stub, Method::Get, &path, None, self.timeout + wait).await?)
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

    fn run(&self, target: &str) -> Result<(Address, crucible_core::Plan), ClientError> {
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
