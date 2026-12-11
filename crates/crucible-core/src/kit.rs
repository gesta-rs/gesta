//! The type-erased boundary between the typed domain and hosts. Everything here is JSON.

use serde::{Deserialize, Serialize};

use crate::{Address, Context, Json, KitError, Millis, ObjectKind, StreamId};

/// Who caused an event and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventMeta {
    pub command_id: String,
    pub correlation_id: String,
    pub at: Millis,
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
}

/// What travels between objects through outboxes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
    /// An aggregate's event, delivered to a view or policy key.
    Event { source: StreamId, event: StoredEvent },
    /// A command sent by a policy to an aggregate.
    Command { command: String, payload: Json, meta: SendMeta },
}

/// A message staged in the sender's outbox, in the same transaction as the commit that caused it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Outgoing {
    pub target: Address,
    pub message: Message,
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
}

/// Input to [`AggregateKit::record`]: events decided elsewhere (imports, test fixtures).
#[derive(Debug, Clone, Copy)]
pub struct RecordInput<'a> {
    pub id: &'a str,
    pub state: Option<&'a Json>,
    pub version: u64,
    pub events: &'a [Json],
    pub meta: &'a SendMeta,
    pub now: Millis,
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
    /// Fans out to views only: history never re-triggers policies.
    fn record(&self, input: RecordInput<'_>) -> Result<Commit, KitError>;
    /// Rebuild state from the full event log (after a `STATE_REV` bump).
    fn refold(&self, events: &[StoredEvent]) -> Result<Json, KitError>;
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
