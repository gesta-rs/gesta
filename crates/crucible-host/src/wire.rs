//! Types that cross object boundaries (Worker → object, object → object), serialised as JSON.

use std::ops::RangeInclusive;

use crucible_core::{Json, Message, Millis, SendMeta, StreamId};
use serde::{Deserialize, Serialize};

use crate::HostError;

/// A command addressed to one aggregate instance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CommandRequest {
    pub command: String,
    pub payload: Json,
    pub meta: SendMeta,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum CommandResponse {
    /// Committed now, or earlier with the same id (`receipt.duplicate`).
    Accepted { receipt: Receipt },
    /// `decide` refused. Nothing was written; sending it again decides again.
    Rejected { rejection: Json },
    /// The id was already used for a different command (different name or payload).
    CommandIdReused { command_id: String },
}

/// Proof that a command was accepted. Resending the command returns the same receipt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    pub stream: StreamId,
    pub command_id: String,
    /// Stream version after the command.
    pub version: u64,
    /// How many events the command appended (ending at `version`).
    pub events: u64,
    pub reply: Json,
    pub at: Millis,
    /// True when this receipt is returned for a resend.
    #[serde(default)]
    pub duplicate: bool,
    /// Consistency token ([`crate::Token`], encoded): read a view "after" it to see this
    /// command's effect on it. It carries the commit's stamp, and a mark for each view key the
    /// command's events reached (none, when they reached no view).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub token: String,
    /// True when the command's events reached more view keys than a token can list
    /// ([`crate::MAX_MARKS`], [`crate::MAX_TOKEN_LEN`]): the token carries the stamp alone
    /// ([`crate::Token::overflowed`]). It still orders the next command, but a read after it
    /// answers at once, not caught up. Absent (false) otherwise.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub token_overflowed: bool,
    /// The object's causal stamp after the command ([`crucible_core::hlc`]): its last event's,
    /// or for a command that recorded nothing, the latest before it. The token carries it too.
    #[serde(default)]
    pub hlc: u64,
}

impl Receipt {
    /// Sequence numbers of the events this command appended (empty if it appended none).
    pub fn seqs(&self) -> RangeInclusive<u64> {
        (self.version + 1 - self.events)..=self.version
    }
}

/// An object's current state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    /// Aggregates: stream version. Consumers: number of events applied.
    pub version: u64,
    pub state: Json,
}

/// A read of a view key after a consistency token.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReadAfter {
    #[serde(flatten)]
    pub snapshot: Snapshot,
    /// False if the wait ran out first: `snapshot` is the key's state then, without some of the
    /// token's events.
    pub caught_up: bool,
}

/// One outbox row on the wire. `id` is only meaningful to the sender.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeliverItem {
    pub id: i64,
    pub message: Message,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeliverRequest {
    /// Sender's object name, for diagnostics.
    pub from: String,
    pub items: Vec<DeliverItem>,
}

/// Outcomes for a prefix of the request's items: processing stops at the first failure.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeliverResponse {
    pub outcomes: Vec<ItemOutcome>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ItemOutcome {
    Delivered {
        note: Note,
    },
    Failed {
        error: String,
        retryable: bool,
        /// "Not yet" ([`HostError::defer`]): retry after this many ms, without counting an
        /// attempt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        defer: Option<Millis>,
    },
}

impl ItemOutcome {
    pub fn failed(error: impl Into<String>, retryable: bool) -> Self {
        ItemOutcome::Failed { error: error.into(), retryable, defer: None }
    }

    pub fn from_error(error: &HostError) -> Self {
        ItemOutcome::Failed {
            error: error.to_string(),
            retryable: error.retryable(),
            defer: error.defer(),
        }
    }
}

/// What a delivered message did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Note {
    /// An aggregate accepted the command (`receipt.duplicate` if it already had).
    Accepted { receipt: Receipt },
    /// An aggregate rejected the command. Delivered all the same: rejections are domain outcomes.
    Rejected { command: String, rejection: Json },
    /// A consumer applied the event.
    Applied,
    /// A consumer had already applied the event.
    Duplicate,
    /// A binding (a queue) accepted the message.
    Sent,
}

impl DeliverResponse {
    /// Process `items` in order with `each`, stopping at the first failure.
    pub fn collect(
        items: &[DeliverItem],
        mut each: impl FnMut(&Message) -> Result<Note, HostError>,
    ) -> Self {
        let mut outcomes = Vec::with_capacity(items.len());
        for item in items {
            match each(&item.message) {
                Ok(note) => outcomes.push(ItemOutcome::Delivered { note }),
                Err(error) => {
                    outcomes.push(ItemOutcome::from_error(&error));
                    break;
                }
            }
        }
        Self { outcomes }
    }
}

/// Messages bound for one target, oldest first.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Lane {
    /// Target object name.
    pub target: String,
    pub items: Vec<DeliverItem>,
}

/// What an alarm should deliver now.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DrainPlan {
    pub lanes: Vec<Lane>,
}

impl DrainPlan {
    pub fn is_empty(&self) -> bool {
        self.lanes.is_empty()
    }
}

/// How one lane went: a delivered prefix, then at most one failure.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LaneReport {
    pub target: String,
    pub delivered: Vec<i64>,
    pub failure: Option<LaneFailure>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LaneFailure {
    pub id: i64,
    pub error: String,
    pub retryable: bool,
    /// Retry after this many ms without counting an attempt ([`ItemOutcome::Failed::defer`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defer: Option<Millis>,
}

impl LaneReport {
    /// Pair a lane with the receiver's outcomes. Items past the outcomes stay queued.
    pub fn from_outcomes(lane: &Lane, outcomes: &[ItemOutcome]) -> Self {
        let mut report = Self { target: lane.target.clone(), delivered: Vec::new(), failure: None };
        for (item, outcome) in lane.items.iter().zip(outcomes) {
            match outcome {
                ItemOutcome::Delivered { .. } => report.delivered.push(item.id),
                ItemOutcome::Failed { error, retryable, defer } => {
                    report.failure = Some(LaneFailure {
                        id: item.id,
                        error: error.clone(),
                        retryable: *retryable,
                        defer: *defer,
                    });
                    break;
                }
            }
        }
        report
    }

    /// The whole lane failed before the receiver answered (transport error, timeout).
    pub fn failed(lane: &Lane, error: impl Into<String>, retryable: bool) -> Self {
        Self {
            target: lane.target.clone(),
            delivered: Vec::new(),
            failure: lane.items.first().map(|item| LaneFailure {
                id: item.id,
                error: error.into(),
                retryable,
                defer: None,
            }),
        }
    }

    /// The whole lane was refused for now (the receiver answered "not yet" for all of it).
    pub fn deferred(lane: &Lane, error: impl Into<String>, defer: Millis) -> Self {
        let mut report = Self::failed(lane, error, true);
        if let Some(failure) = &mut report.failure {
            failure.defer = Some(defer);
        }
        report
    }
}

/// A message given up on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeadLetter {
    pub target: String,
    pub message: Json,
    pub attempts: u32,
    pub error: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DrainSummary {
    pub delivered: usize,
    pub retrying: usize,
    /// Failures that were "not yet" ([`LaneFailure::defer`]): retried later, no attempt counted.
    pub deferred: usize,
    pub dead: Vec<DeadLetter>,
    /// Rows still queued after this drain.
    pub remaining: u64,
    /// Receipts deleted because they outlived the retention window.
    pub pruned: u64,
}
