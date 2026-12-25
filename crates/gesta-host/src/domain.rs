//! How code outside a model's objects reaches them: [`Domain`], implemented by every platform's
//! client, and [`DomainExt`], the typed calls built on it.
//!
//! | implementation | crate | reaches |
//! |---|---|---|
//! | `Memory` | `gesta-memory` | objects in the same process |
//! | `Client` | `gesta-cloudflare` | Durable Objects, from a Worker |
//! | `Http` | `gesta-client` | a Worker's [`Router`](../gesta_cloudflare/struct.Router.html), from native code |
//!
//! Futures need not be `Send` (Workers' are not).

use std::{
    fmt,
    future::{Future, IntoFuture},
    marker::PhantomData,
    pin::Pin,
};

use gesta_core::{
    Address, Aggregate, Command, Compaction, Context, DELETE_REWRITE, Decision, Handler, Handles,
    Json, Millis, ObjectKind, Projection, Rewrite, Saga, SendMeta, View,
};
use serde::de::DeserializeOwned;

use crate::reveal::{Answer, RevealError, Revealed};
use crate::{
    CaughtUp, CommandRequest, CommandResponse, Compacted, DecideRequest, ReadAfter, Receipt,
    RewriteRequest, RewriteResponse, Snapshot, Token,
};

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
    /// answers the same receipt, or [`crate::HostError::ReceiptDeleted`] (410) once a delete of
    /// the instance removed it.
    async fn command(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, Self::Error>;

    /// Send a decision's command: decided against every instance it involves, and recorded at
    /// all of them or at none ([`gesta_core::Decision`]). A resend with the same command id
    /// answers the same receipt, whose `parts` name each instance's events.
    async fn decision(&self, request: &DecideRequest) -> Result<CommandResponse, Self::Error>;

    /// Verify both credentials and sign the union with the current key.
    async fn merge_tokens(&self, left: &Token, right: &Token) -> Result<Token, Self::Error>;

    /// The object's version and state now. An object never written reads as its initial state.
    async fn read(&self, target: &Address) -> Result<Snapshot, Self::Error>;

    /// View key `target` once it has applied what `token` lists, or, if the platform's wait
    /// runs out first, as it is then with `caught_up: false`.
    async fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, Self::Error>;

    /// Whether projection `projection` (SQL or handler) has delivered every event `token` lists
    /// for it, waiting up to the platform's read wait: each listed stream's source answers.
    /// An event dead-lettered on its way counts as delivered and is named in `skipped`; a
    /// stream whose lane to a handler is stopped is named in `stopped`. The untyped call behind
    /// [`DomainExt::caught_up`] and [`DomainExt::handled`].
    async fn projected(&self, projection: &str, token: &Token) -> Result<CaughtUp, Self::Error>;

    /// What each sealed value in `sealed` holds (each in its wire form), in order. Each subject's
    /// holder is asked once, and never through a cache: a forget is seen at once. The outer
    /// error is the call's; each value's own is a [`RevealError`].
    async fn reveal(&self, sealed: &[Json]) -> Result<Vec<Answer>, Self::Error>;

    /// Forget named subject `subject`: its key object deletes the key and keeps a tombstone, for
    /// good. Every value sealed under it stays where it is and no longer opens, and a command
    /// that seals under it is refused with 410. Forgetting twice changes nothing.
    async fn forget(&self, subject: &str) -> Result<(), Self::Error>;

    /// Rewrite aggregate instance `target`'s stored history, or delete it
    /// ([`gesta_core::Rewrite`], [`gesta_core::DELETE_REWRITE`]): the untyped call behind
    /// [`DomainExt::rewrite`] and [`DomainExt::delete`]. A rewrite running in the
    /// background is waited for, up to the platform's read wait (`GESTA_READ_WAIT_MS`), and
    /// then answers its progress ([`RewriteResponse::Accepted`]): send the same request again
    /// for its outcome. A resend of a finished rewrite answers what it answered.
    async fn rewrite_history(
        &self,
        target: &Address,
        request: &RewriteRequest,
    ) -> Result<RewriteResponse, Self::Error>;

    /// Replace aggregate instance `target`'s history with a roll-up of its state
    /// ([`gesta_core::Compaction`]): the untyped call behind [`DomainExt::compact`]. Answered
    /// once the roll-up is stored. The events before it are removed in the background, each once
    /// every consumer has been sent it and the keeper holds it. Asked again with nothing appended
    /// since, it writes nothing and answers the same.
    async fn compact_history(&self, target: &Address) -> Result<Compacted, Self::Error>;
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
        SendCommand { domain: self, id, command, meta, after: Vec::new(), aggregate: PhantomData }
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
        SendDecision { domain: self, command, meta, after: Vec::new(), decision: PhantomData }
    }

    /// Rewrite `R`'s aggregate instance `id` with `input`, as `rewrite_id`: the caller's
    /// idempotency key, so a resend must reuse it. Awaited, it sends the request again until
    /// the rewrite is no longer running, and answers how it ended; `.no_wait()` answers the
    /// first answer.
    ///
    /// ```ignore
    /// let ended = domain.rewrite::<SealNotes>("acc-1", &(), "seal-notes-1").await?;
    /// ```
    fn rewrite<'a, R: Rewrite>(
        &'a self,
        id: &'a str,
        input: &'a R::Input,
        rewrite_id: impl Into<String>,
    ) -> SendRewrite<'a, Self> {
        let input = serde_json::to_value(input)
            .map_err(|e| CodecError::Encode(format!("{}'s input: {e}", R::NAME)));
        let target = Address::aggregate(<R::Of as Aggregate>::NAME, id);
        SendRewrite {
            domain: self,
            target,
            rewrite: R::NAME,
            input,
            id: rewrite_id.into(),
            wait: true,
        }
    }

    /// Delete aggregate `A`'s instance `id`, as `rewrite_id`, waiting as
    /// [`DomainExt::rewrite`] does. `A` must be declared `.deletable()`.
    fn delete<'a, A: Aggregate>(
        &'a self,
        id: &'a str,
        rewrite_id: impl Into<String>,
    ) -> SendRewrite<'a, Self> {
        let target = Address::aggregate(A::NAME, id);
        SendRewrite {
            domain: self,
            target,
            rewrite: DELETE_REWRITE,
            input: Ok(Json::Null),
            id: rewrite_id.into(),
            wait: true,
        }
    }

    /// Compact `C`'s aggregate instance `id` ([`Domain::compact_history`]).
    ///
    /// ```ignore
    /// let compacted = domain.compact::<BringForward>("acc-1").await?;
    /// ```
    async fn compact<C: Compaction>(&self, id: &str) -> Result<Compacted, Self::Error> {
        self.compact_history(&Address::aggregate(<C::Of as Aggregate>::NAME, id)).await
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
        sealed: &gesta_core::Sealed<T>,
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

    /// Whether SQL projection `P`'s database holds what `token` lists ([`Domain::projected`]).
    async fn caught_up<P: Projection>(&self, token: &Token) -> Result<CaughtUp, Self::Error> {
        self.projected(P::NAME, token).await
    }

    /// Whether handler `H` has written what `token` lists to its store ([`Domain::projected`]).
    async fn handled<H: Handler>(&self, token: &Token) -> Result<CaughtUp, Self::Error> {
        self.projected(H::NAME, token).await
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
    after: Vec<&'a Token>,
    aggregate: PhantomData<fn() -> A>,
}

impl<'a, D: ?Sized, A, C> SendCommand<'a, D, A, C> {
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
    pub fn after(mut self, token: &'a Token) -> Self {
        self.after.push(token);
        self
    }
}

async fn after<D: Domain + ?Sized>(domain: &D, tokens: &[&Token]) -> Result<String, D::Error> {
    let Some((first, rest)) = tokens.split_first() else { return Ok(String::new()) };
    let mut merged = std::borrow::Cow::Borrowed(*first);
    for next in rest {
        merged = std::borrow::Cow::Owned(domain.merge_tokens(&merged, next).await?);
    }
    Ok(merged.encode())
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
            let meta = SendMeta { after: after(self.domain, &self.after).await?, ..self.meta };
            let request = CommandRequest { command: C::NAME.to_string(), payload, meta };
            let target = Address::aggregate(A::NAME, self.id);
            Ok(sent(self.domain.command(&target, &request).await?)?)
        })
    }
}

/// A rewrite or delete on its way ([`DomainExt::rewrite`], [`DomainExt::delete`]): await it.
#[must_use = "a rewrite is sent only when awaited"]
pub struct SendRewrite<'a, D: ?Sized> {
    domain: &'a D,
    target: Address,
    rewrite: &'static str,
    input: Result<Json, CodecError>,
    id: String,
    wait: bool,
}

impl<D: ?Sized> SendRewrite<'_, D> {
    /// Answer the first answer, [`RewriteResponse::Accepted`] for a rewrite still running,
    /// instead of sending again until it ends.
    pub fn no_wait(mut self) -> Self {
        self.wait = false;
        self
    }
}

impl<'a, D: Domain + ?Sized> IntoFuture for SendRewrite<'a, D> {
    type Output = Result<RewriteResponse, D::Error>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let request = RewriteRequest {
                rewrite: self.rewrite.to_string(),
                input: self.input?,
                id: self.id,
            };
            loop {
                // Each request waits, up to the platform's read wait, before answering progress.
                let answer = self.domain.rewrite_history(&self.target, &request).await?;
                if !self.wait || !matches!(answer, RewriteResponse::Accepted { .. }) {
                    return Ok(answer);
                }
            }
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
    after: Vec<&'a Token>,
    decision: PhantomData<fn() -> X>,
}

impl<'a, D: ?Sized, X: Decision> SendDecision<'a, D, X> {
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
    pub fn after(mut self, token: &'a Token) -> Self {
        self.after.push(token);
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
            let meta = SendMeta { after: after(self.domain, &self.after).await?, ..self.meta };
            let request = DecideRequest { decision: X::NAME.to_string(), payload, meta };
            Ok(sent(self.domain.decision(&request).await?)?)
        })
    }
}
