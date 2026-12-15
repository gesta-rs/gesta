//! How code outside a model's objects reaches them: [`Domain`], implemented by every platform's
//! client, and [`DomainExt`], the typed calls built on it.
//!
//! | implementation | crate | reaches |
//! |---|---|---|
//! | `Memory` | `crucible-memory` | objects in the same process |
//! | `Client` | `crucible-cloudflare` | Durable Objects, from a Worker |
//! | `Http` | `crucible-client` | a Worker's [`Router`](../crucible_cloudflare/struct.Router.html), from native code |
//!
//! Futures need not be `Send` (Workers' are not).

use std::{
    fmt,
    future::{Future, IntoFuture},
    marker::PhantomData,
    pin::Pin,
};

use crucible_core::{
    Address, Aggregate, Command, Context, Decision, Handles, Json, Millis, ObjectKind, Saga,
    SendMeta, View,
};
use serde::de::DeserializeOwned;

use crate::reveal::{Answer, RevealError, Revealed};
use crate::{CommandRequest, CommandResponse, DecideRequest, ReadAfter, Receipt, Snapshot, Token};

/// A typed call could not encode its command or decode an answer: the caller's types differ
/// from the model the objects run.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CodecError {
    #[error("cannot encode {0}")]
    Encode(String),
    #[error("cannot decode {0}")]
    Decode(String),
}

/// What a [`Domain`]'s calls fail with.
pub trait DomainError: std::error::Error + From<CodecError> {
    /// The HTTP status the error answers with, as every platform maps it
    /// ([`crate::HostError::status`]); `0` when no answer came.
    fn status(&self) -> u16;

    /// Whether sending the same call again could succeed.
    fn retryable(&self) -> bool;

    /// "Not yet": retry after this many ms, without counting an attempt.
    fn defer(&self) -> Option<Millis>;
}

/// A model's objects, as a client reaches them.
#[allow(async_fn_in_trait)]
pub trait Domain {
    type Error: DomainError;

    /// Send a command to the aggregate instance `target`. A resend with the same command id
    /// answers the same receipt.
    async fn command(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, Self::Error>;

    /// Send a decision's command: decided against every instance it involves, and recorded at
    /// all of them or at none ([`crucible_core::Decision`]). A resend with the same command id
    /// answers the same receipt, whose `parts` name each instance's events.
    async fn decision(&self, request: &DecideRequest) -> Result<CommandResponse, Self::Error>;

    /// The object's version and state now. An object never written reads as its initial state.
    async fn read(&self, target: &Address) -> Result<Snapshot, Self::Error>;

    /// View key `target` once it has applied what `token` lists, or, if the platform's wait
    /// runs out first, as it is then with `caught_up: false`.
    async fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, Self::Error>;

    /// What each sealed value in `sealed` holds (each in its wire form), in order. Each subject's
    /// holder is asked once, and never through a cache: a forget is seen at once. The outer
    /// error is the call's; each value's own is a [`RevealError`].
    async fn reveal(&self, sealed: &[Json]) -> Result<Vec<Answer>, Self::Error>;

    /// Forget named subject `subject`: its key object deletes the key and keeps a tombstone, for
    /// good. Every value sealed under it stays where it is and no longer opens, and a command
    /// that seals under it is refused with 410. Forgetting twice changes nothing.
    async fn forget(&self, subject: &str) -> Result<(), Self::Error>;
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

/// A saga's state as [`DomainExt::saga`] reads it.
#[derive(Debug, Clone, PartialEq)]
pub struct SagaState<T> {
    /// `None` until an event starts the saga, and again once it is forgotten (its retention
    /// after finishing).
    pub state: Option<T>,
    pub finished: bool,
}

fn decode<T: DeserializeOwned>(what: &str, value: Json) -> Result<T, CodecError> {
    serde_json::from_value(value).map_err(|e| CodecError::Decode(format!("{what}: {e}")))
}

/// The typed calls, for every [`Domain`].
#[allow(async_fn_in_trait)]
pub trait DomainExt: Domain {
    /// Send `command` to aggregate `A`'s instance `id`, as `command_id`: the caller's
    /// idempotency key, so a resend must reuse it. Set more with the builder, then await it:
    ///
    /// ```ignore
    /// let sent = domain.send::<Account, Deposit>("acc-1", &deposit, "dep-7").after(&token).await?;
    /// ```
    fn send<'a, A, C>(
        &'a self,
        id: &'a str,
        command: &'a C,
        command_id: impl Into<String>,
    ) -> SendCommand<'a, Self, A, C>
    where
        A: Handles<C>,
        C: Command,
    {
        let command_id = command_id.into();
        let meta =
            SendMeta { correlation_id: command_id.clone(), command_id, ..SendMeta::default() };
        SendCommand { domain: self, id, command, meta, aggregate: PhantomData }
    }

    /// Send `command` to decision `D`, as `command_id`: decided against every instance it
    /// involves, and recorded at all of them or at none. Set more with the builder, as for
    /// [`DomainExt::send`], then await it:
    ///
    /// ```ignore
    /// let sent = domain.decide::<Move>(&move_money, "move-7").after(&token).await?;
    /// ```
    fn decide<'a, D: Decision>(
        &'a self,
        command: &'a D::Command,
        command_id: impl Into<String>,
    ) -> SendDecision<'a, Self, D> {
        let command_id = command_id.into();
        let meta =
            SendMeta { correlation_id: command_id.clone(), command_id, ..SendMeta::default() };
        SendDecision { domain: self, command, meta, decision: PhantomData }
    }

    /// View `V`'s state at `key`.
    async fn view<V: View>(&self, key: &str) -> Result<Versioned<V::State>, Self::Error> {
        let snapshot = self.read(&Address::view(V::NAME, key)).await?;
        let state = decode(V::NAME, snapshot.state)?;
        Ok(Versioned { version: snapshot.version, state, caught_up: true })
    }

    /// What `sealed` holds ([`Domain::reveal`]), decoded as `T`.
    async fn reveal_one<T: serde::Serialize + DeserializeOwned>(
        &self,
        sealed: &crucible_core::Sealed<T>,
    ) -> Result<Result<Revealed<T>, RevealError>, Self::Error> {
        let wire = serde_json::to_value(sealed)
            .map_err(|e| CodecError::Encode(format!("a sealed value: {e}")))?;
        let answer = self.reveal(std::slice::from_ref(&wire)).await?.into_iter().next();
        Ok(match answer {
            Some(Ok(Revealed::Value(value))) => {
                Ok(Revealed::Value(decode("a sealed value", value)?))
            }
            Some(Ok(Revealed::Forgotten)) => Ok(Revealed::Forgotten),
            Some(Err(error)) => Err(error),
            None => Err(RevealError::Unavailable("no answer".into())),
        })
    }

    /// View `V`'s state at `key` once it reflects the commands whose receipts' tokens were merged
    /// into `token` (or after the platform's wait, with `caught_up: false`).
    async fn view_after<V: View>(
        &self,
        key: &str,
        token: &Token,
    ) -> Result<Versioned<V::State>, Self::Error> {
        let read = self.read_after(&Address::view(V::NAME, key), token).await?;
        let state = decode(V::NAME, read.snapshot.state)?;
        Ok(Versioned { version: read.snapshot.version, state, caught_up: read.caught_up })
    }

    /// Aggregate `A`'s state for instance `id`.
    async fn state<A: Aggregate>(&self, id: &str) -> Result<Versioned<A::State>, Self::Error> {
        let snapshot = self.read(&Address::aggregate(A::NAME, id)).await?;
        let state = decode(A::NAME, snapshot.state)?;
        Ok(Versioned { version: snapshot.version, state, caught_up: true })
    }

    /// Saga `S`'s state at `key`.
    async fn saga<S: Saga>(
        &self,
        key: &str,
    ) -> Result<Versioned<SagaState<S::State>>, Self::Error> {
        let snapshot = self.read(&Address::new(ObjectKind::Saga, S::NAME, key)).await?;
        let state = match snapshot.state {
            Json::Null => None,
            state => Some(decode(S::NAME, state)?),
        };
        let state = SagaState { state, finished: snapshot.finished };
        Ok(Versioned { version: snapshot.version, state, caught_up: true })
    }
}

impl<D: Domain + ?Sized> DomainExt for D {}

/// A command on its way ([`DomainExt::send`]): set its correlation, context and causes, then
/// await it.
#[must_use = "a command is sent only when awaited"]
pub struct SendCommand<'a, D: ?Sized, A, C> {
    domain: &'a D,
    id: &'a str,
    command: &'a C,
    meta: SendMeta,
    aggregate: PhantomData<fn() -> A>,
}

impl<D: ?Sized, A, C> SendCommand<'_, D, A, C> {
    /// Tie the command to the work that caused it; the command id by default.
    pub fn correlation(mut self, correlation_id: impl Into<String>) -> Self {
        self.meta.correlation_id = correlation_id.into();
        self
    }

    /// Context passed to `decide` (the authenticated actor, say). It is part of the idempotency
    /// fingerprint. Only clients inside the platform set it: over HTTP the Worker's `Router`
    /// derives it from the request's credentials.
    pub fn context(mut self, context: Context) -> Self {
        self.meta.context = context;
        self
    }

    /// Send the command after the commands whose receipts carried `token`: its events are
    /// stamped after theirs, and its deliveries to the view keys `token` lists wait there until
    /// theirs are applied. Repeat to send after several.
    pub fn after(mut self, token: &Token) -> Self {
        after(&mut self.meta, token);
        self
    }
}

fn after(meta: &mut SendMeta, token: &Token) {
    meta.hlc = meta.hlc.max(token.hlc());
    crucible_core::Mark::merge(&mut meta.marks, token.causes());
}

fn sent<C: Command>(response: CommandResponse) -> Result<Sent<C>, CodecError> {
    Ok(match response {
        CommandResponse::Accepted { receipt } => {
            let reply = decode(C::NAME, receipt.reply.clone())?;
            Sent::Accepted { reply, receipt }
        }
        CommandResponse::Rejected { rejection } => Sent::Rejected(decode(C::NAME, rejection)?),
        CommandResponse::CommandIdReused { .. } => Sent::CommandIdReused,
    })
}

impl<'a, D, A, C> IntoFuture for SendCommand<'a, D, A, C>
where
    D: Domain + ?Sized,
    A: Handles<C> + 'a,
    C: Command + 'a,
{
    type Output = Result<Sent<C>, D::Error>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let payload = serde_json::to_value(self.command)
                .map_err(|e| CodecError::Encode(format!("{}: {e}", C::NAME)))?;
            let request = CommandRequest { command: C::NAME.to_string(), payload, meta: self.meta };
            let target = Address::aggregate(A::NAME, self.id);
            Ok(sent(self.domain.command(&target, &request).await?)?)
        })
    }
}

/// A decision on its way ([`DomainExt::decide`]): set its correlation, context and causes, then
/// await it.
#[must_use = "a decision is sent only when awaited"]
pub struct SendDecision<'a, D: ?Sized, X: Decision> {
    domain: &'a D,
    command: &'a X::Command,
    meta: SendMeta,
    decision: PhantomData<fn() -> X>,
}

impl<D: ?Sized, X: Decision> SendDecision<'_, D, X> {
    /// Tie the decision to the work that caused it; the command id by default.
    pub fn correlation(mut self, correlation_id: impl Into<String>) -> Self {
        self.meta.correlation_id = correlation_id.into();
        self
    }

    /// Context passed to `decide`, as for [`SendCommand::context`].
    pub fn context(mut self, context: Context) -> Self {
        self.meta.context = context;
        self
    }

    /// Send the decision after the commands whose receipts carried `token`, as for
    /// [`SendCommand::after`].
    pub fn after(mut self, token: &Token) -> Self {
        after(&mut self.meta, token);
        self
    }
}

impl<'a, D, X> IntoFuture for SendDecision<'a, D, X>
where
    D: Domain + ?Sized,
    X: Decision,
{
    type Output = Result<Sent<X::Command>, D::Error>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let name = <X::Command as Command>::NAME;
            let payload = serde_json::to_value(self.command)
                .map_err(|e| CodecError::Encode(format!("{name}: {e}")))?;
            let request = DecideRequest { decision: X::NAME.to_string(), payload, meta: self.meta };
            Ok(sent(self.domain.decision(&request).await?)?)
        })
    }
}
