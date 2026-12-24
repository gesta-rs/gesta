use std::{cell::RefCell, collections::BTreeMap, fmt::Debug};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{
    DELETE_REWRITE, Decision, Json, KitError, Rewrite, StreamId,
    bindings::{Binding, Queue},
    decision::PendingDecide,
    json::derive_id,
};

/// Milliseconds since the Unix epoch. Always supplied by the host; domain code never reads a clock.
pub type Millis = u64;

/// The longest timer key, in bytes ([`Effects::schedule`]).
pub const MAX_TIMER_KEY_LEN: usize = 128;

/// When a timer fires. The host resolves `After` against its clock as it writes the commit that
/// scheduled the timer, so `decide` and `react` stay pure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum When {
    /// This many milliseconds after the commit that schedules it.
    After(Millis),
    /// At this time, in milliseconds since the Unix epoch. A time in the past fires at once.
    At(Millis),
}

impl When {
    /// The time this fires at, for a commit written at `now`. Capped at
    /// [`crate::MAX_SAFE_INTEGER`], which every platform stores exactly.
    pub fn resolve(self, now: Millis) -> Millis {
        let at = match self {
            Self::After(millis) => now.saturating_add(millis),
            Self::At(at) => at,
        };
        at.min(crate::MAX_SAFE_INTEGER as Millis)
    }
}

/// Refuse a timer key that is empty or over [`MAX_TIMER_KEY_LEN`] bytes.
pub(crate) fn check_timer_key(key: &str) -> Result<(), KitError> {
    if key.is_empty() || key.len() > MAX_TIMER_KEY_LEN {
        return Err(KitError::InvalidTimerKey {
            key: key.chars().take(40).collect(),
            bytes: key.len(),
        });
    }
    Ok(())
}

/// Request context captured at the edge (e.g. the authenticated actor) and passed to `decide`.
///
/// It is part of a command's idempotency fingerprint, so it must be the same on every resend of
/// one command: per-attempt data such as trace ids belongs in `SendMeta::correlation_id`.
pub type Context = BTreeMap<String, Json>;

/// Something that happened. Stored forever, so its serialised form is a compatibility contract.
///
/// Typically an enum with `#[serde(tag = "type")]`; `kind` names the variant.
pub trait Event: Serialize + DeserializeOwned + Clone + Debug + 'static {
    /// Stable discriminator, stored alongside the payload (for routing, filtering and tooling).
    fn kind(&self) -> &'static str;

    /// Schema revision of this event's payload (of its kind), stored with it. Bump it when the
    /// kind's shape changes, and add an upcaster from the old revision ([`crate::upcast`]).
    fn rev(&self) -> u32 {
        1
    }

    /// The current revision of every kind, so a model can check each has upcasters from every
    /// older revision. `#[derive(Event)]` lists them; empty means unknown (only the upcasters
    /// themselves are checked).
    fn revisions() -> &'static [(&'static str, u32)] {
        &[]
    }

    /// Upcasters from older revisions of this event's kinds ([`crate::upcast`]).
    fn upcasters() -> &'static [crate::Upcaster] {
        &[]
    }
}

/// A request to an aggregate, with a typed reply and a typed rejection.
///
/// Rejections are part of the contract ("insufficient funds"), never persisted, and re-decided if
/// the same command is sent again.
pub trait Command: Serialize + DeserializeOwned + Debug + 'static {
    /// Stable wire name, e.g. `"Withdraw"`.
    const NAME: &'static str;
    type Reply: Serialize + DeserializeOwned + Debug + 'static;
    type Rejection: Serialize + DeserializeOwned + Debug + 'static;
}

/// A consistency boundary: one single-writer stream of events per id.
///
/// Implement it on a marker type (`pub struct Account;`); state lives in [`Aggregate::State`].
pub trait Aggregate: Sized + 'static {
    /// Stable name, e.g. `"Account"`. Part of every stored object's name: renaming orphans data.
    const NAME: &'static str;
    /// Bump when `State`'s shape or `evolve` changes: hosts discard the stored snapshot and refold
    /// the state from the instance's own event log.
    const STATE_REV: u32 = 1;
    type State: Serialize + DeserializeOwned + Clone + Debug + 'static;
    type Event: Event;

    fn initial() -> Self::State;
    fn evolve(state: &mut Self::State, event: &Self::Event);
}

/// How an aggregate handles one command type. `decide` must be pure, total and must not panic.
pub trait Handles<C: Command>: Aggregate {
    fn decide(
        state: &Self::State,
        command: &C,
        cx: &Cx<'_>,
    ) -> Result<Vec<Self::Event>, C::Rejection>;

    /// Computed from the state *after* the new events were applied.
    fn reply(state: &Self::State, events: &[Self::Event]) -> C::Reply;
}

/// What `decide` may know besides state and command, and the timers it may schedule.
#[derive(Debug, Clone, Copy)]
pub struct Cx<'a> {
    /// The aggregate instance id.
    pub id: &'a str,
    /// Version before this command (number of events so far).
    pub version: u64,
    /// The host's clock when the command arrived.
    pub now: Millis,
    pub command_id: &'a str,
    pub context: &'a Context,
    /// Where [`Cx::schedule_self`] collects timers; `None` drops them ([`Cx::new`]).
    pub(crate) timers: Option<&'a RefCell<SelfTimers>>,
}

/// Commands `decide` scheduled for its own instance ([`Cx::schedule_self`]), in order, and
/// whether it forgets the instance's own subject ([`Cx::forget_self`]).
#[derive(Debug, Default)]
pub(crate) struct SelfTimers {
    pub timers: Vec<(When, &'static str, Json)>,
    pub forget: bool,
    pub error: Option<KitError>,
}

impl<'a> Cx<'a> {
    /// A context for calling `decide` directly, as a unit test does. Timers it schedules are
    /// dropped: test those with a story, which can wait for them (`Story::wait`).
    pub fn new(
        id: &'a str,
        version: u64,
        now: Millis,
        command_id: &'a str,
        context: &'a Context,
    ) -> Self {
        Self { id, version, now, command_id, context, timers: None }
    }

    /// A deterministic id for something this command creates (stable across resends).
    pub fn derive_id(&self, salt: &str) -> String {
        derive_id(&[self.command_id, salt])
    }

    /// Send `command` to this same instance at `when`. The timer is part of the commit: a
    /// rejected decision schedules nothing, and an accepted one schedules it exactly once. When
    /// it fires, `decide` sees the command like any other, so it refuses one that no longer
    /// applies; there is no other way to cancel it. Its command id is derived from this
    /// command's, and it carries this command's correlation id and context.
    ///
    /// The aggregate must handle `C`: otherwise the decision fails with 500
    /// ([`KitError::UnhandledSelfCommand`](crate::KitError::UnhandledSelfCommand)) and nothing
    /// is written.
    pub fn schedule_self<C: Command>(&self, when: When, command: C) {
        let Some(cell) = self.timers else { return };
        let Ok(mut timers) = cell.try_borrow_mut() else { return };
        match serde_json::to_value(&command) {
            Ok(payload) => timers.timers.push((when, C::NAME, payload)),
            Err(error) => {
                timers.error.get_or_insert(KitError::encode(C::NAME, error));
            }
        }
    }

    /// Forget this instance's own subject ([`crate::Sealed::own`]) in this commit: its key is
    /// deleted and a tombstone kept, for good. Every value sealed under it stays where it is
    /// and no longer opens, and a later command that seals under it is refused with 410. The
    /// instance keeps accepting other commands. A rejected decision forgets nothing.
    ///
    /// The model must have a vault ([`crate::ModelBuilder::vault`]): otherwise the command is
    /// refused with 400 and nothing is written.
    pub fn forget_self(&self) {
        let Some(cell) = self.timers else { return };
        let Ok(mut effects) = cell.try_borrow_mut() else { return };
        effects.forget = true;
    }
}

/// An event together with where and when it happened, as seen by views and policies.
#[derive(Debug, Clone, PartialEq)]
pub struct Envelope<E> {
    pub stream: StreamId,
    pub seq: u64,
    /// Business time: when the event was committed, by its object's wall clock.
    pub at: Millis,
    /// Causal stamp ([`crate::hlc`]): a cause's stamp is always smaller than its effect's.
    pub hlc: u64,
    pub command_id: String,
    pub correlation_id: String,
    pub event: E,
}

/// The keys an event is routed to for one consumer (a view key or a policy key).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Keys(Vec<String>);

impl Keys {
    pub fn none() -> Self {
        Self(Vec::new())
    }

    pub fn one(key: impl Into<String>) -> Self {
        Self(vec![key.into()])
    }

    pub fn many<I, K>(keys: I) -> Self
    where
        I: IntoIterator<Item = K>,
        K: Into<String>,
    {
        Self(keys.into_iter().map(Into::into).collect())
    }

    pub fn iter(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(String::as_str)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// A keyed read model. Each key is its own single-writer object.
pub trait View: 'static {
    /// Stable name, e.g. `"AccountSummary"`.
    const NAME: &'static str;
    /// Bump when `State` or `evolve` changes: each key refolds from its own stored inputs.
    const REV: u32 = 1;
    type State: Serialize + DeserializeOwned + Clone + Debug;

    fn initial(key: &str) -> Self::State;
}

/// How a split view's key is read ([`crate::ViewBuilder::split`]): each partition folds the
/// events of the sources that hash to it, and the key's state combines theirs.
///
/// Combining the partitions' states must equal folding every event at one key. Sums, counts,
/// sets, maps by source and the top N hold. Whatever depends on the order of two sources' events
/// does not.
pub trait Combine: View {
    /// The state of `key`, from every partition's in order: `initial(key)` for one that has
    /// applied nothing. Pure, like `evolve`, and it must not panic.
    fn combine(key: &str, parts: &[Self::State]) -> Self::State;
}

/// How a view folds events of aggregate `A`.
pub trait ViewOf<A: Aggregate>: View {
    /// Which keys of this view an event updates. Defaults to the aggregate id.
    fn keys(event: &Envelope<A::Event>) -> Keys {
        Keys::one(&event.stream.id)
    }

    fn evolve(state: &mut Self::State, event: &Envelope<A::Event>);
}

/// Reacts to events by sending commands. Delivery is at least once and in order per key, and the
/// commands it sends get deterministic ids, so each reaction takes effect once.
pub trait Policy: 'static {
    /// Stable name, e.g. `"WelcomeBonus"`.
    const NAME: &'static str;
}

/// How a policy reacts to events of aggregate `A`. `react` must be pure and must not panic.
pub trait PolicyOf<A: Aggregate>: Policy {
    /// Which policy key (ordering lane) an event goes to. Defaults to the aggregate id.
    fn keys(event: &Envelope<A::Event>) -> Keys {
        Keys::one(&event.stream.id)
    }

    fn react(event: &Envelope<A::Event>, effects: &mut Effects);
}

/// What a policy wants done: commands to send (each declared with `PolicyBuilder::sends`),
/// decisions, rewrites and deletes to send, messages to enqueue (each queue declared with
/// `PolicyBuilder::enqueues`), and timers to schedule or cancel.
#[derive(Debug, Default)]
pub struct Effects {
    pub(crate) sends: Vec<PendingSend>,
    pub(crate) decides: Vec<PendingDecide>,
    pub(crate) rewrites: Vec<PendingRewrite>,
    pub(crate) enqueues: Vec<(&'static str, Json)>,
    pub(crate) timers: Vec<PendingTimer>,
    pub(crate) forgets: Vec<String>,
    pub(crate) error: Option<KitError>,
}

#[derive(Debug)]
pub(crate) struct PendingSend {
    pub aggregate: &'static str,
    pub id: String,
    pub command: &'static str,
    pub payload: Json,
}

/// A rewrite or delete a policy or saga sends ([`Effects::rewrite`], [`Effects::delete`]).
#[derive(Debug)]
pub(crate) struct PendingRewrite {
    pub aggregate: &'static str,
    pub id: String,
    /// The rewrite's name, or [`DELETE_REWRITE`].
    pub rewrite: &'static str,
    pub input: Json,
}

impl PendingRewrite {
    pub(crate) fn new<R: Rewrite>(
        id: impl Into<String>,
        input: &R::Input,
    ) -> Result<Self, KitError> {
        let input =
            serde_json::to_value(input).map_err(|error| KitError::encode(R::NAME, error))?;
        let aggregate = <R::Of as crate::Aggregate>::NAME;
        Ok(Self { aggregate, id: id.into(), rewrite: R::NAME, input })
    }

    pub(crate) fn delete<A: crate::Aggregate>(id: impl Into<String>) -> Self {
        Self { aggregate: A::NAME, id: id.into(), rewrite: DELETE_REWRITE, input: Json::Null }
    }

    /// The message to the instance, sent as `id`, if `consumer` declared the rewrite (a pair
    /// of the aggregate and the rewrite's name, [`DELETE_REWRITE`] for a delete).
    pub(crate) fn outgoing(
        self,
        consumer: &str,
        declared: &std::collections::BTreeSet<(&'static str, &'static str)>,
        id: String,
    ) -> Result<crate::Outgoing, KitError> {
        if !declared.contains(&(self.aggregate, self.rewrite)) {
            return Err(KitError::UndeclaredRewrite {
                consumer: consumer.into(),
                aggregate: self.aggregate.into(),
                rewrite: self.rewrite.into(),
            });
        }
        Ok(crate::Outgoing {
            target: crate::Address::aggregate(self.aggregate, self.id).into(),
            message: crate::Message::Rewrite {
                rewrite: self.rewrite.into(),
                input: self.input,
                id,
            },
        })
    }
}

/// A timer a policy scheduled or cancelled ([`Effects::schedule`], [`Effects::cancel`]).
#[derive(Debug)]
pub(crate) enum PendingTimer {
    Schedule { key: String, when: When, send: PendingSend },
    Cancel(String),
}

impl Effects {
    fn pending<A, C>(&mut self, id: impl Into<String>, command: &C) -> Option<PendingSend>
    where
        A: Handles<C>,
        C: Command,
    {
        match serde_json::to_value(command) {
            Ok(payload) => {
                Some(PendingSend { aggregate: A::NAME, id: id.into(), command: C::NAME, payload })
            }
            Err(error) => {
                self.error.get_or_insert(KitError::encode(C::NAME, error));
                None
            }
        }
    }

    /// Send `command` to aggregate `A` instance `id`.
    pub fn send<A, C>(&mut self, id: impl Into<String>, command: C)
    where
        A: Handles<C>,
        C: Command,
    {
        if let Some(send) = self.pending::<A, C>(id, &command) {
            self.sends.push(send);
        }
    }

    /// Send decision `D` with `command` ([`crate::Decision`]); declare it with
    /// `PolicyBuilder::decides`. It goes to the decision's primary, the instance its command
    /// involves whose object name sorts first, under an id derived from the event as a send's
    /// is, so a redelivered event decides once. A command that involves no instance fails the
    /// reaction.
    pub fn decide<D: Decision>(&mut self, command: D::Command) {
        match PendingDecide::new::<D>(&command) {
            Ok(decide) => self.decides.push(decide),
            Err(error) => {
                self.error.get_or_insert(error);
            }
        }
    }

    /// Rewrite `R`'s aggregate instance `id` with `input` ([`crate::Rewrite`]); declare it with
    /// `PolicyBuilder::rewrites`. It is sent from the outbox in the instance's lane, under an
    /// id derived from the event as a send's is, so a redelivered event rewrites once. It waits
    /// in the lane, counting no attempt, while the rewrite runs in the background or another
    /// holds the instance: what follows it in the lane reaches the instance once it is done.
    ///
    /// A policy hears no outcome. A rewrite that ends failed is dead-lettered at the policy, with
    /// the kind of failure and without `input` or the error, which can quote what it was to erase.
    /// It is not sent again: use a saga where that matters.
    pub fn rewrite<R: Rewrite>(&mut self, id: impl Into<String>, input: &R::Input) {
        match PendingRewrite::new::<R>(id, input) {
            Ok(rewrite) => self.rewrites.push(rewrite),
            Err(error) => {
                self.error.get_or_insert(error);
            }
        }
    }

    /// Delete aggregate `A`'s instance `id` ([`crate::DELETE_REWRITE`]); declare it with
    /// `PolicyBuilder::deletes`. Sent, waited for, and dead-lettered if it fails, as
    /// [`Effects::rewrite`] is.
    pub fn delete<A: crate::Aggregate>(&mut self, id: impl Into<String>) {
        self.rewrites.push(PendingRewrite::delete::<A>(id));
    }

    /// Send `command` to aggregate `A` instance `id` at `when`, unless the timer `key` is
    /// cancelled first. Declare the command with `PolicyBuilder::sends`, as for
    /// [`Effects::send`].
    ///
    /// A policy's timers belong to its key: scheduling a key that has a pending timer replaces
    /// it, and a later event for the same key may [`Effects::cancel`] it. Keys are 1 to
    /// [`MAX_TIMER_KEY_LEN`] bytes. When the timer fires, its command joins the end of the lane
    /// to `A`'s instance, and is delivered (at least once, deduplicated by its derived id) as a
    /// sent command is.
    pub fn schedule<A, C>(
        &mut self,
        key: impl Into<String>,
        when: When,
        id: impl Into<String>,
        command: C,
    ) where
        A: Handles<C>,
        C: Command,
    {
        let key = key.into();
        if let Err(error) = check_timer_key(&key) {
            self.error.get_or_insert(error);
            return;
        }
        if let Some(send) = self.pending::<A, C>(id, &command) {
            self.timers.push(PendingTimer::Schedule { key, when, send });
        }
    }

    /// Cancel the timer `key` of this policy key, if it has not fired. Cancelling and firing
    /// are transactions of the same object, so a timer either fires or is cancelled, never
    /// both. Cancelling a key with no pending timer does nothing.
    pub fn cancel(&mut self, key: impl Into<String>) {
        let key = key.into();
        if let Err(error) = check_timer_key(&key) {
            self.error.get_or_insert(error);
            return;
        }
        self.timers.push(PendingTimer::Cancel(key));
    }

    /// Put `message` on the queue bound as `queue`. It is sent from the outbox like a command
    /// (once the reaction commits, retried until it is accepted) and reaches the queue's consumer
    /// as a [`crate::Queued`] with a stable id.
    pub fn enqueue<M: serde::Serialize + 'static>(
        &mut self,
        queue: Binding<Queue<M>>,
        message: &M,
    ) {
        match serde_json::to_value(message) {
            Ok(body) => self.enqueues.push((queue.name(), body)),
            Err(error) => {
                self.error.get_or_insert(KitError::encode(queue.name(), error));
            }
        }
    }

    /// Forget named subject `subject` ([`crate::Sealed::to`]): its key object deletes the key
    /// and keeps a tombstone, for good. It is sent from the outbox like a command, at least
    /// once; a second forget changes nothing. The model must have a vault: otherwise the
    /// reaction fails, and its delivery is retried until it is dead-lettered.
    pub fn forget(&mut self, subject: impl Into<String>) {
        let subject = subject.into();
        match crate::sealed::check_subject(&subject) {
            Ok(()) => self.forgets.push(subject),
            Err(_) => {
                self.error.get_or_insert(KitError::BadSubject { subject });
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.sends.is_empty()
            && self.decides.is_empty()
            && self.rewrites.is_empty()
            && self.enqueues.is_empty()
            && self.timers.is_empty()
            && self.forgets.is_empty()
    }
}
