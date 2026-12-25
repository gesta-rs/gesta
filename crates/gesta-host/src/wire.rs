//! Types that cross object boundaries (Worker → object, object → object), serialised as JSON.

use std::ops::RangeInclusive;

use gesta_core::{
    Control, Counts, Json, Message, Millis, Outcome, Plan, SendMeta, StoredEvent, StreamId,
};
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
    /// The object's causal stamp after the command ([`gesta_core::hlc`]): its last event's,
    /// or for a command that recorded nothing, the latest before it. The token carries it too.
    #[serde(default)]
    pub hlc: u64,
    /// A decision's parts, one per instance it involved, the primary's first; empty for a
    /// command. `stream`, `version` and `events` above are the primary's part.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parts: Vec<Part>,
}

/// A rewrite of one aggregate instance's stored history ([`gesta_core::Rewrite`]), or its
/// delete ([`gesta_core::DELETE_REWRITE`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RewriteRequest {
    /// The rewrite's name, or `$delete`.
    pub rewrite: String,
    /// What the rewrite is given (`null` for a delete). Blanked once the rewrite ends.
    pub input: Json,
    /// The rewrite's id: resending it answers what it answered. Callers may not use `~`.
    pub id: String,
}

/// How an instance answered a [`RewriteRequest`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum RewriteResponse {
    /// Every event, copy and the state are rewritten. `200`.
    Done { receipt: RewriteReceipt },
    /// Recorded, and running in the background: send the id again for the outcome. `202`.
    Accepted { progress: RewriteProgress },
    /// Stopped at an event it could not rewrite, or at a rollback past a consumer it has to
    /// tell. Events already rewritten stay rewritten; a fixed rewrite under a new id converges. A
    /// delete that stopped keeps every event, and `changed` counts the ones it told of. `422`.
    Failed { error: String, changed: u64 },
    /// The id was already used with another rewrite or input. `409`.
    RewriteIdReused { id: String },
}

/// Proof that a rewrite is done. Resending its id returns the same receipt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RewriteReceipt {
    pub stream: StreamId,
    pub rewrite_id: String,
    /// How many events it replaced or dropped.
    pub changed: u64,
    /// Consistency token ([`crate::Token`], encoded).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub token: String,
}

/// How far a rewrite running in the background has come ([`RewriteResponse::Accepted`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RewriteProgress {
    pub rewrite_id: String,
    /// `waiting`, `running`, `recall`, `copies` or `refold`.
    pub state: String,
    /// The last position handled, of the history or of the refold.
    pub cursor: u64,
    /// The version the instance had when the rewrite was accepted: it rewrites up to here.
    pub through: u64,
    pub changed: u64,
}

/// What a compaction answers ([`crate::Object::compact`]). All zero for an instance never
/// written.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Compacted {
    /// The instance's version, with the roll-up.
    pub version: u64,
    /// The events in its latest roll-up.
    pub rolled: u64,
    /// The version that roll-up was computed at: every event at or below it is removed, once each
    /// consumer has been sent it and the keeper holds it.
    pub base: u64,
    /// The last position removed so far.
    pub floor: u64,
}

/// How an instance's compaction stands ([`crate::Object::compaction_status`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionStatus {
    pub version: u64,
    /// The version the latest roll-up was computed at; 0 if there is none.
    pub base: u64,
    /// The last position removed, by a compaction or a delete.
    pub floor: u64,
    /// Whether removal is under way, or waits to try again after `error`.
    pub removing: bool,
    /// Events handed to the keeper and removed, over every compaction.
    pub removed: u64,
    /// Consumers that hold copies of removed events: a rewrite is recalled from each.
    pub holders: u64,
    /// What keeps the events up to `base` from being removed: a route (`view:{Name}`,
    /// `projection:{Name}`), a view key still merging (`view:{Name}/{key}`), `outbox` or `held`
    /// messages that carry one of them, or a `keeper` that has yet to take a recall.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned: Option<String>,
    /// Why the last step failed, or why the instance's own roll-up was refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// What a decision recorded on one instance ([`Receipt::parts`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Part {
    pub stream: StreamId,
    /// The instance's version after the part: its events are the last `events` before it.
    pub version: u64,
    pub events: u64,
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
    /// A view key still merging history from a backfill: `state` is the prefix applied so far.
    #[serde(default, skip_serializing_if = "is_false")]
    pub merging: bool,
    /// A saga that has finished: `state` is its last, kept until it is pruned.
    #[serde(default, skip_serializing_if = "is_false")]
    pub finished: bool,
}

impl Snapshot {
    /// A snapshot of `state` at `version`, neither merging nor finished.
    pub fn new(version: u64, state: Json) -> Self {
        Self { version, state, merging: false, finished: false }
    }
}

fn is_false(value: &bool) -> bool {
    !*value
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

/// Where a consumer's backfill run stands ([`crate::Object::run_status`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    /// No run has started.
    Idle,
    /// A pass is walking the directory, or sources that joined have not reported.
    Discovering,
    /// A merge target's go pass: its barrier has passed, and keys merge what was fed to them.
    Merging,
    /// A rewrite run's pass is walking the directory: instances are rewriting their history.
    Rewriting,
    /// Every source has caught up, or every instance a rewrite run reached has rewritten its
    /// history and staged its notices.
    Complete,
    /// The directory is removing the rewrite input and stopping late pokes.
    Closing,
    /// Every directory node acknowledged closure. The original results remain available.
    Closed,
}

/// One pass of a run: when it began and finished, and what the directory reported.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PassStatus {
    pub pass: u64,
    /// A merge target's second pass: its barrier has passed, and sources send `Go`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub go: bool,
    pub began: Millis,
    pub finished: Option<Millis>,
    pub counts: Counts,
}

/// A consumer's backfill run, as `GET /_gesta/backfill/…` answers it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunStatus {
    pub target: String,
    pub state: RunState,
    pub plan: Option<Plan>,
    pub began: Option<Millis>,
    pub finished: Option<Millis>,
    /// When all directory roots acknowledged closure, independent of when the pass finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_at: Option<Millis>,
    pub passes: Vec<PassStatus>,
    /// Sources that joined the run (they found the target lagging) and have not reported.
    pub late: u64,
    /// What the sources that joined directly reported.
    pub joined: Counts,
    /// Keys with more feeds than the hot-key threshold, the first 20 reported. Partition such a
    /// key (by day, region or hash) and sum the parts on read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hot: Vec<HotKey>,
    /// A rewrite run's failed instances, the first 20 by id. Each pass's `counts.failed` counts
    /// them all.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<gesta_core::RunFailure>,
}

/// What waking many objects found ([`crate::Object::touch`] on each): how many exist and were
/// woken, and how many had no object behind them (nothing was created for those).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Touched {
    pub touched: u64,
    pub missing: u64,
}

/// A merge key fed by many sources ([`RunStatus::hot`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HotKey {
    pub key: String,
    pub feeds: u64,
}

/// A merge key's request for a source's history (`/pull`): the target's events for `key` after
/// `after` and through `until`, at most `limit` of them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullRequest {
    pub target: String,
    /// The key's object name.
    pub key: String,
    pub source: StreamId,
    pub after: u64,
    pub until: u64,
    pub limit: usize,
}

/// A source's answer to a [`PullRequest`]: the events it found for the key, how far it read,
/// and whether that reached `until`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PullAnswer {
    pub source: StreamId,
    /// The request's `after`: the key stores the answer only if this is still its cursor.
    pub after: u64,
    pub events: Vec<StoredEvent>,
    pub reached: u64,
    pub done: bool,
    /// How many rewrites of its history the source had folded when it answered: a key that
    /// has heard of a later one drops the answer and pulls again.
    #[serde(default)]
    pub rewrites: u64,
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
    /// The target's store did not answer, or asked to wait: no fault of the item, so no attempt
    /// is counted. The lane backs off, doubling to [`crate::Limits::max_backoff`], for as long
    /// as the store is away.
    Unavailable {
        error: String,
    },
}

impl ItemOutcome {
    pub fn failed(error: impl Into<String>, retryable: bool) -> Self {
        ItemOutcome::Failed { error: error.into(), retryable, defer: None }
    }

    /// What a delivery that committed answers: delivered, or, for a rewrite still running
    /// ([`Note::Running`]), sent again later without counting an attempt.
    pub fn from_note(note: Note) -> Self {
        match note {
            Note::Running { progress } => ItemOutcome::Failed {
                error: format!(
                    "rewrite {} is {}, {} of {} events changed",
                    progress.rewrite_id, progress.state, progress.changed, progress.through
                ),
                retryable: true,
                defer: Some(crate::REWRITING_RETRY),
            },
            note => ItemOutcome::Delivered { note },
        }
    }

    /// What a delivery to `object` answers where the running build does not host it. The sender's
    /// build does, so one of the two still runs another build, during a rollout or a rollback:
    /// sent again after [`crate::BUILD_RETRY`], without counting an attempt.
    pub fn not_hosted(object: &str) -> Self {
        ItemOutcome::Failed {
            error: format!("{object} is not in the build that answers for it"),
            retryable: true,
            defer: Some(crate::BUILD_RETRY),
        }
    }

    pub fn from_error(error: &HostError) -> Self {
        ItemOutcome::Failed {
            error: error.to_string(),
            retryable: error.retryable(),
            defer: error.defer(),
        }
    }
}

/// How an object answers a delivery it could not take ([`crate::Object::refusal`]).
#[derive(Debug, Clone, PartialEq)]
pub struct Refusal {
    pub outcome: ItemOutcome,
    /// What the outcome leaves out, for the platform to log: the event refused, and why.
    pub withheld: Option<String>,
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
    /// A consumer had already applied the event; or an aggregate the command, and a delete has
    /// removed its reply since ([`HostError::ReceiptDeleted`]).
    Duplicate,
    /// A view key parked the event until it has applied the event's causes: the sender's lane
    /// moves on.
    Parked,
    /// A binding (a queue) accepted the message.
    Sent,
    /// Backfill messages for the sender, applied as it completes the delivery, once: a node or
    /// instance that answers a pass at once (`Report`), a leaf that knows a listed instance's
    /// barrier has passed (`Settled`).
    Answered { answers: Vec<Control> },
    /// An aggregate finished the rewrite a policy or saga sent ([`Message::Rewrite`]).
    Rewrote { receipt: RewriteReceipt },
    /// An aggregate's rewrite stopped at an event it could not rewrite. Delivered all the same:
    /// a failure is the rewrite's outcome, as a rejection is a command's.
    RewriteFailed { rewrite: String, error: String, changed: u64 },
    /// An aggregate accepted the rewrite and runs it in the background: the delivery is
    /// committed, and sent again after [`crate::REWRITING_RETRY`] without counting an attempt
    /// ([`ItemOutcome::from_note`]).
    Running { progress: RewriteProgress },
}

impl DeliverResponse {
    /// Process `items` in order with `each`, stopping at the first failure.
    pub fn collect(
        items: &[DeliverItem],
        mut each: impl FnMut(&Message) -> Result<Note, HostError>,
    ) -> Self {
        let mut outcomes = Vec::with_capacity(items.len());
        for item in items {
            let outcome = match each(&item.message) {
                Ok(note) => ItemOutcome::from_note(note),
                Err(error) => ItemOutcome::from_error(&error),
            };
            let failed = !matches!(outcome, ItemOutcome::Delivered { .. });
            outcomes.push(outcome);
            if failed {
                break;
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
    /// A `sink:` lane whose head was refused: send one entry a call, so the entry at fault is
    /// the one that fails ([`crate::handlers`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub narrow: bool,
    /// How many rewrites of its history the source had folded when it planned this. A failure
    /// that comes after another is recorded without its error, which can quote the old history.
    #[serde(default)]
    pub rewrites: u64,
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
    /// Only dropped events were consumed. No handler acknowledged a write.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dropped_only: bool,
    pub failure: Option<LaneFailure>,
    /// What delivered messages were answered with ([`Note::Answered`]), by message id.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answers: Vec<(i64, Control)>,
    /// How delivered commands were answered, by message id: what a saga hears back.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outcomes: Vec<(i64, Outcome)>,
    /// The lane's ([`Lane::rewrites`]).
    #[serde(default)]
    pub rewrites: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LaneFailure {
    pub id: i64,
    pub error: String,
    pub retryable: bool,
    /// Retry after this many ms without counting an attempt ([`ItemOutcome::Failed::defer`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defer: Option<Millis>,
    /// The store was away ([`ItemOutcome::Unavailable`]): no attempt is counted, and the lane
    /// backs off for as long as it stays away.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unavailable: bool,
    /// A refusal or deferral from the receiver, rather than a lost request or answer.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub answered: bool,
}

impl LaneReport {
    /// Pair a lane with the receiver's outcomes. Items past the outcomes stay queued.
    pub fn from_outcomes(lane: &Lane, outcomes: &[ItemOutcome]) -> Self {
        let mut report = Self {
            target: lane.target.clone(),
            delivered: Vec::new(),
            dropped_only: false,
            failure: None,
            answers: Vec::new(),
            outcomes: Vec::new(),
            rewrites: lane.rewrites,
        };
        for (item, outcome) in lane.items.iter().zip(outcomes) {
            match outcome {
                ItemOutcome::Delivered { note } => {
                    report.dropped_only = (report.delivered.is_empty() || report.dropped_only)
                        && matches!(&item.message, Message::Sink { event, .. }
                            if event.kind == gesta_core::DROPPED_KIND);
                    report.delivered.push(item.id);
                    match note {
                        Note::Answered { answers } => {
                            report.answers.extend(answers.iter().map(|a| (item.id, a.clone())));
                        }
                        Note::Accepted { receipt } => report.outcomes.push((
                            item.id,
                            Outcome::Accepted {
                                reply: receipt.reply.clone(),
                                hlc: receipt.hlc,
                                marks: crate::Token::decode(&receipt.token)
                                    .map(|token| token.causes())
                                    .unwrap_or_default(),
                            },
                        )),
                        Note::Rejected { rejection, .. } => report
                            .outcomes
                            .push((item.id, Outcome::Rejected { rejection: rejection.clone() })),
                        Note::Rewrote { receipt } => report.outcomes.push((
                            item.id,
                            Outcome::Accepted {
                                reply: serde_json::to_value(receipt).unwrap_or_default(),
                                hlc: 0,
                                marks: crate::Token::decode(&receipt.token)
                                    .map(|token| token.causes())
                                    .unwrap_or_default(),
                            },
                        )),
                        Note::RewriteFailed { error, changed, .. } => report.outcomes.push((
                            item.id,
                            Outcome::Rejected {
                                rejection: serde_json::json!({ "error": error, "changed": changed }),
                            },
                        )),
                        Note::Applied
                        | Note::Duplicate
                        | Note::Parked
                        | Note::Sent
                        | Note::Running { .. } => {}
                    }
                }
                ItemOutcome::Failed { error, retryable, defer } => {
                    report.failure = Some(LaneFailure {
                        id: item.id,
                        error: error.clone(),
                        retryable: *retryable,
                        defer: *defer,
                        unavailable: false,
                        answered: true,
                    });
                    break;
                }
                ItemOutcome::Unavailable { error } => {
                    report.failure = Some(LaneFailure {
                        id: item.id,
                        error: error.clone(),
                        retryable: true,
                        defer: None,
                        unavailable: true,
                        answered: false,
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
            dropped_only: false,
            answers: Vec::new(),
            outcomes: Vec::new(),
            rewrites: lane.rewrites,
            failure: lane.items.first().map(|item| LaneFailure {
                id: item.id,
                error: error.into(),
                retryable,
                defer: None,
                unavailable: false,
                answered: false,
            }),
        }
    }

    /// The whole lane's store was away ([`ItemOutcome::Unavailable`]).
    pub fn unavailable(lane: &Lane, error: impl Into<String>) -> Self {
        let mut report = Self::failed(lane, error, true);
        if let Some(failure) = &mut report.failure {
            failure.unavailable = true;
        }
        report
    }

    /// The whole lane was refused for now (the receiver answered "not yet" for all of it).
    pub fn deferred(lane: &Lane, error: impl Into<String>, defer: Millis) -> Self {
        let mut report = Self::failed(lane, error, true);
        if let Some(failure) = &mut report.failure {
            failure.defer = Some(defer);
            failure.answered = true;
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
    /// Failures because the target was away ([`ItemOutcome::Unavailable`]): no attempt counted.
    pub unavailable: usize,
    /// Refusals held while their lane's breaker is open: no attempt counted.
    pub held: usize,
    /// Those of a rewrite's or a delete's batch, which is held until its database takes it. The
    /// Worker logs each.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub not_erased: Vec<NotErased>,
    /// Lanes whose breaker opened or closed in this drain. The Worker logs each.
    pub changes: Vec<LaneChange>,
    pub dead: Vec<DeadLetter>,
    /// Rows still queued after this drain.
    pub remaining: u64,
    /// Receipts deleted because they outlived the retention window.
    pub pruned: u64,
}

/// A rewrite's or a delete's batch that projection `projection`'s database refused: it still holds
/// what the batch erases.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotErased {
    pub projection: String,
    pub rewrite: String,
    /// The database's error, which can quote what is to be erased: each word that is neither in the
    /// batch's own SQL nor one databases say of any SQL is replaced with `…`.
    pub error: String,
}

/// What a source answers of one projection's progress on its stream
/// ([`crate::Object::projected`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Projected {
    /// Nothing of the projection at or below the asked seq waits here, and backfill has staged
    /// it.
    pub caught_up: bool,
    /// The lane to the projection is stopped behind an entry.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stopped: bool,
    /// Events at or below the asked seq dead-lettered on their way (a SQL tier's skips, a
    /// handler's skipped stops).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<u64>,
}

/// Whether a projection has delivered what a token lists ([`crate::Domain::projected`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaughtUp {
    /// Every event the token lists for the projection is delivered: applied, or skipped.
    pub caught_up: bool,
    /// The token's events that were dead-lettered on their way instead.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<Skip>,
    /// Streams whose lane to the projection is stopped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stopped: Vec<StreamId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Skip {
    pub stream: StreamId,
    pub seq: u64,
}

impl CaughtUp {
    /// The answer for a token from each source's: caught up when every source is.
    pub fn of(answers: impl IntoIterator<Item = (StreamId, Projected)>) -> Self {
        let mut all = CaughtUp { caught_up: true, ..CaughtUp::default() };
        for (stream, answer) in answers {
            all.caught_up &= answer.caught_up;
            if answer.stopped {
                all.stopped.push(stream.clone());
            }
            all.skipped
                .extend(answer.skipped.into_iter().map(|seq| Skip { stream: stream.clone(), seq }));
        }
        all
    }
}

/// A lane whose state changed in a drain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaneChange {
    pub lane: String,
    pub change: Change,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    /// The store remained unavailable through the reporting threshold.
    Outage { elapsed: Millis },
    /// The store confirmed an application after a reported outage.
    Recovered { elapsed: Millis },
    /// [`crate::Limits::breaker_dead`] dead letters in a row, or a rewrite's batch refused
    /// `max_attempts` times: nothing more is dead-lettered.
    BreakerOpened,
    /// A batch applied.
    BreakerClosed,
    /// A `sink:` lane's head ran out of attempts: dead-lettered, it stays, and nothing more is
    /// sent until it is replayed or skipped.
    Stopped,
    /// A stopped lane was replayed or skipped.
    Resumed,
}

/// What to do with a stopped `sink:` lane's entry ([`crate::Object::resume_lane`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Resume {
    /// Fresh attempts for the entry. Its dead letter goes: refused again, it is dead-lettered
    /// again.
    Replay,
    /// Drop the entry (its dead letter stays) and carry on with the next.
    Skip,
}

/// A key's state: what a key object answers ([`crate::Object::key_get`]), and what a reveal
/// finds in the key's row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum KeyAnswer {
    /// The subject's data key, wrapped by the root key it names.
    Key(crate::vault::Wrapped),
    /// No key was ever made: nothing was sealed under the subject.
    Absent,
    /// The subject was forgotten: its key is gone for good.
    Forgotten,
}

/// `POST /_gesta/reveal`: sealed values, each in its wire form ([`crate::Domain::reveal`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RevealRequest {
    pub sealed: Vec<Json>,
}

/// What each value of a [`RevealRequest`] holds, in order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RevealResponse {
    pub revealed: Vec<crate::reveal::Answer>,
}
