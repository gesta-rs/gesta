//! The type-erased boundary between the typed domain and hosts. Everything here is JSON.

use serde::{Deserialize, Serialize};

use crate::{
    Address, BindingKind, Context, Json, KitError, Millis, ObjectKind, Statement, StreamId,
};

/// Who caused an event and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventMeta {
    pub command_id: String,
    pub correlation_id: String,
    /// Business time: the wall clock of the object that committed the event.
    pub at: Millis,
    /// Causal stamp ([`crate::hlc`]). Zero for events stored before stamps existed: use
    /// [`EventMeta::stamp`], which falls back to `at`.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub hlc: u64,
}

impl EventMeta {
    /// The event's causal stamp; for events stored before stamps existed, its wall-clock time.
    pub fn stamp(&self) -> u64 {
        if self.hlc == 0 { crate::hlc::from_millis(self.at) } else { self.hlc }
    }
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// An event as persisted: `seq` is its position in its stream, starting at 1.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredEvent {
    pub seq: u64,
    pub kind: String,
    pub rev: u32,
    pub payload: Json,
    pub meta: EventMeta,
}

/// Metadata travelling with a command.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SendMeta {
    /// Idempotency key: resending the same command with the same id returns the original receipt.
    pub command_id: String,
    pub correlation_id: String,
    #[serde(default, skip_serializing_if = "Context::is_empty")]
    pub context: Context,
    /// The causal stamp of what caused this command (an event a policy reacted to, a receipt a
    /// client passes back): the events it records are stamped after it. Not part of the
    /// idempotency fingerprint.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub hlc: u64,
}

/// What travels between objects through outboxes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
    /// An aggregate's event, delivered to a view or policy key.
    Event { source: StreamId, event: StoredEvent },
    /// A command sent by a policy to an aggregate.
    Command { command: String, payload: Json, meta: SendMeta },
    /// A message a policy enqueued, for a queue binding. Its `id` is the same every time the
    /// policy reacts to the same event, so consumers can dedupe (queues deliver at least once).
    Enqueue { id: String, body: Json, correlation_id: String },
    /// What a projection made of event `seq` of `source`, for its database.
    Project { projection: String, source: StreamId, seq: u64, statements: Vec<Statement> },
}

/// Where an outbox message goes: an object of the model, or one of the Worker's bindings.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Target {
    Object(Address),
    Binding { kind: BindingKind, name: String },
}

impl Target {
    pub fn queue(name: impl Into<String>) -> Self {
        Self::Binding { kind: BindingKind::Queue, name: name.into() }
    }

    pub fn d1(name: impl Into<String>) -> Self {
        Self::Binding { kind: BindingKind::D1, name: name.into() }
    }

    /// The object, if this is one.
    pub fn object(&self) -> Option<&Address> {
        match self {
            Self::Object(address) => Some(address),
            Self::Binding { .. } => None,
        }
    }
}

impl std::fmt::Display for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Object(address) => address.fmt(f),
            Self::Binding { kind: BindingKind::Queue, name } => write!(f, "queue:{name}"),
            Self::Binding { kind: BindingKind::D1, name } => write!(f, "d1:{name}"),
            Self::Binding { kind: BindingKind::R2, name } => write!(f, "r2:{name}"),
            Self::Binding { kind: BindingKind::StoreSecret, name } => {
                write!(f, "store_secret:{name}")
            }
        }
    }
}

impl From<Address> for Target {
    fn from(address: Address) -> Self {
        Self::Object(address)
    }
}

/// A message staged in the sender's outbox, in the same transaction as the commit that caused it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Outgoing {
    pub target: Target,
    pub message: Message,
}

/// What a queue consumer receives for a message a policy enqueued: decode a queue batch as
/// `Queued<YourMessage>`. `id` is the same on every delivery of the message, so dedupe by it. It
/// starts with the reserved `~`, so it cannot be a command id itself: to send a command in
/// response, derive the command's id from it ([`crate::derive_id`]`(&[&queued.id, "…"])`), so a
/// redelivered message sends the same command and takes effect once.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Queued<M = Json> {
    pub id: String,
    pub body: M,
    pub correlation_id: String,
}

/// Input to [`AggregateKit::handle`].
#[derive(Debug, Clone, Copy)]
pub struct HandleInput<'a> {
    pub id: &'a str,
    /// Current state; `None` means the aggregate's initial state.
    pub state: Option<&'a Json>,
    pub version: u64,
    pub command: &'a str,
    pub payload: &'a Json,
    pub meta: &'a SendMeta,
    pub now: Millis,
    /// Stamp of the first event this commit records ([`crate::hlc::next`]); the rest follow it.
    pub hlc: u64,
}

/// Input to [`AggregateKit::record`]: events decided elsewhere (imports, test fixtures).
#[derive(Debug, Clone, Copy)]
pub struct RecordInput<'a> {
    pub id: &'a str,
    pub state: Option<&'a Json>,
    pub version: u64,
    pub events: &'a [Json],
    /// For history written by older code (stories' `given_stored`): the kind and revision each
    /// of `events` was stored at, in order. Those are upcast to be applied, but stored and sent as
    /// given. Empty: every event is at its current revision.
    pub stored_as: &'a [(String, u32)],
    pub meta: &'a SendMeta,
    pub now: Millis,
    /// Stamp of the first event, as in [`HandleInput::hlc`].
    pub hlc: u64,
}

/// Everything a host must persist atomically for an accepted command.
#[derive(Debug, Clone, PartialEq)]
pub struct Commit {
    pub state: Json,
    pub version: u64,
    pub events: Vec<StoredEvent>,
    pub reply: Json,
    /// Deliveries to every consumer key the new events route to, computed at commit time.
    pub outbox: Vec<Outgoing>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Handled {
    Rejected { rejection: Json },
    Accepted(Commit),
}

/// An aggregate type, erased to JSON.
pub trait AggregateKit: Send + Sync {
    fn name(&self) -> &'static str;
    fn state_rev(&self) -> u32;
    fn commands(&self) -> Vec<&'static str>;
    fn initial(&self) -> Result<Json, KitError>;
    /// Decide, evolve, reply and fan out. Pure: the host persists the result.
    fn handle(&self, input: HandleInput<'_>) -> Result<Handled, KitError>;
    /// Append already-decided events (imports, story `given`): evolve, no decide, reply is `null`.
    /// Fans out to views and projections, never to policies: history never re-triggers effects.
    fn record(&self, input: RecordInput<'_>) -> Result<Commit, KitError>;
    /// Rebuild state from the full event log (after a `STATE_REV` bump).
    fn refold(&self, events: &[StoredEvent]) -> Result<Json, KitError> {
        self.fold(self.initial()?, events)
    }
    /// Continue a refold: evolve `state` with the next `events` of the log, oldest first. Events
    /// must already be at their current revision ([`Self::upcast`]).
    fn fold(&self, state: Json, events: &[StoredEvent]) -> Result<Json, KitError>;
    /// `event` brought up to the current revision of its kind ([`crate::upcast`]), for readers
    /// of history outside the kit (the host's history reader, archives).
    fn upcast(&self, event: StoredEvent) -> Result<StoredEvent, KitError>;
}

/// A view or a policy, erased to JSON.
pub trait ConsumerKit: Send + Sync {
    fn kind(&self) -> ObjectKind;
    fn name(&self) -> &'static str;
    fn rev(&self) -> u32;
    /// Aggregates this consumer reads.
    fn sources(&self) -> Vec<&'static str>;
    /// Initial state for a key (`null` for policies).
    fn initial(&self, key: &str) -> Result<Json, KitError>;
    /// Apply one event to one key: views update `state`, policies return commands to send.
    fn apply(
        &self,
        key: &str,
        state: &mut Json,
        source: &StreamId,
        event: &StoredEvent,
    ) -> Result<Vec<Outgoing>, KitError>;
}
