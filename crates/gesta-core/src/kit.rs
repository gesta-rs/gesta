//! The type-erased boundary between the typed domain and hosts. Everything here is JSON.

use serde::{Deserialize, Serialize};

use crate::{
    Address, BindingKind, Context, Json, KitError, Millis, ObjectKind, Statement, StreamId, When,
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
    /// The decision that recorded this event, if one did ([`DecisionTag`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<DecisionTag>,
}

/// What an event a decision recorded keeps of its decision: the attempt, the stamp of its last
/// event, and every part's events. It names no view key, so a view added later finds its groups
/// from it: at a key, the decision's events count as one entry, at `hlc` ([`Group`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionTag {
    pub tx: String,
    pub hlc: u64,
    pub parts: Vec<Span>,
}

/// Events `first..=last` of `stream`: one part of a decision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Span {
    pub stream: StreamId,
    pub first: u64,
    pub last: u64,
}

impl EventMeta {
    /// The event's causal stamp; for events stored before stamps existed, its wall-clock time.
    /// Every event a decision recorded stands at the decision's last stamp: they are one cause,
    /// and what follows from any of them is stamped after all of them.
    pub fn stamp(&self) -> u64 {
        match &self.decision {
            Some(decision) => decision.hlc,
            None if self.hlc == 0 => crate::hlc::from_millis(self.at),
            None => self.hlc,
        }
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

impl StoredEvent {
    /// This event dropped by a rewrite ([`crate::Rewritten::Drop`]): its `seq` and meta kept, its
    /// kind [`crate::DROPPED_KIND`], its revision 0 and its payload `null`. It keeps its place, so
    /// versions, marks, groups and archive ranges still hold, and every reader skips it.
    pub fn dropped(&self) -> StoredEvent {
        StoredEvent {
            seq: self.seq,
            kind: crate::DROPPED_KIND.to_string(),
            rev: 0,
            payload: Json::Null,
            meta: self.meta.clone(),
        }
    }

    /// Whether a rewrite dropped this event ([`Self::dropped`]).
    pub fn is_dropped(&self) -> bool {
        self.kind == crate::DROPPED_KIND
    }
}

/// Most marks a message carries ([`Mark::merge`]).
pub const MAX_MARKS: usize = 512;

/// A cause a message must wait for: its `target` (`view:{Name}/{key}`, or `projection:{Name}`)
/// must have applied `source` through `seq` first. `hlc` is that event's stamp.
///
/// Commits make one for each ordered view key and projection an event is delivered to, and
/// messages carry them on through policies, sagas and commands, so an effect is applied after
/// its causes wherever they were routed.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Mark {
    pub target: String,
    pub source: StreamId,
    pub seq: u64,
    pub hlc: u64,
}

impl Mark {
    /// The target of a view key's marks.
    pub fn view_target(view: &str, key: &str) -> String {
        format!("view:{view}/{key}")
    }

    /// The target of a projection's marks.
    pub fn projection_target(projection: &str) -> String {
        format!("projection:{projection}")
    }

    /// Merge `more` into `marks`: one mark per (target, source), the highest `seq` (each source
    /// is applied in order, so it covers the rest). At most [`MAX_MARKS`] stay, the newest by
    /// `hlc`. Returns how many were dropped.
    pub fn merge(marks: &mut Vec<Mark>, more: impl IntoIterator<Item = Mark>) -> usize {
        let mut merged: std::collections::BTreeMap<(String, StreamId), Mark> =
            std::collections::BTreeMap::new();
        for mark in std::mem::take(marks).into_iter().chain(more) {
            let key = (mark.target.clone(), mark.source.clone());
            match merged.get(&key) {
                Some(kept) if kept.seq >= mark.seq => {}
                _ => {
                    merged.insert(key, mark);
                }
            }
        }
        let mut all: Vec<Mark> = merged.into_values().collect();
        let dropped = all.len().saturating_sub(MAX_MARKS);
        if dropped > 0 {
            all.sort_by(|a, b| b.hlc.cmp(&a.hlc).then_with(|| a.cmp(b)));
            all.truncate(MAX_MARKS);
            all.sort();
        }
        *marks = all;
        dropped
    }
}

/// Metadata travelling with a command.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SendMeta {
    /// Idempotency key: resending the same command with the same id returns the original receipt.
    pub command_id: String,
    pub correlation_id: String,
    #[serde(default, skip_serializing_if = "Context::is_empty")]
    pub context: Context,
    /// Client credential. The front verifies it and replaces it with `hlc` and `marks`
    /// before dispatch. Internal messages never carry a credential.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub after: String,
    /// The causal stamp of what caused this command (an event a policy reacted to, a receipt a
    /// client passes back): the events it records are stamped after it. Not part of the
    /// idempotency fingerprint.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub hlc: u64,
    /// The causes this command inherited ([`Mark`]): what the command's deliveries must wait
    /// for at their targets. Not part of the idempotency fingerprint.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub marks: Vec<Mark>,
}

/// A decision's events at one view key: the key parks each until all have arrived, then applies
/// them in one transaction, so no read of it shows part of the decision ([`crate::Decision`]).
/// The primary of a decision makes it, or a merging key for the decision's events it parks; a
/// client cannot send one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Group {
    /// The decision's attempt.
    pub tx: String,
    /// Every event of the decision routed to this key, the one carrying the group included.
    pub members: Vec<Member>,
}

/// One event of a [`Group`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Member {
    pub source: StreamId,
    pub seq: u64,
}

impl Group {
    /// Whether event `seq` of `source` is one of the group's.
    pub fn has(&self, source: &StreamId, seq: u64) -> bool {
        self.members.iter().any(|member| member.source == *source && member.seq == seq)
    }
}

/// What a [`Message::RewriteProject`] batch's statements are made from.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MadeFrom {
    /// [`crate::RewriteOf`]: an event as it was, and its new version (`None`: dropped, or deleted).
    Event {
        old: Box<StoredEvent>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        new: Option<Box<StoredEvent>>,
    },
    /// [`crate::RecallOf`]: rewrite `name` with `input`, of the events at or below `through`.
    Recall { name: String, input: Json, through: u64 },
}

/// What travels between objects through outboxes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
    /// An aggregate's event, delivered to a view, policy or saga key, with the causes it must
    /// wait for there ([`Mark`]).
    Event {
        source: StreamId,
        event: StoredEvent,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        marks: Vec<Mark>,
        /// The decision's events this view key applies together with this one, if a decision
        /// recorded it and routed two or more of its events here ([`Group`]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        group: Option<Group>,
    },
    /// A command sent by a policy to an aggregate.
    Command { command: String, payload: Json, meta: SendMeta },
    /// A decision a policy or saga sent ([`crate::Effects::decide`], [`crate::Steps::decide`]),
    /// to the instance its command involves whose object name sorts first: its primary.
    Decide { decision: String, payload: Json, meta: SendMeta },
    /// Forget named subject `subject`, for its key object ([`crate::Effects::forget`]).
    Forget { subject: String },
    /// A message a policy enqueued, for a queue binding. Its `id` is the same every time the
    /// policy reacts to the same event, so consumers can dedupe (queues deliver at least once).
    Enqueue { id: String, body: Json, correlation_id: String },
    /// What a projection made of event `seq` of `source`, for its database, with the causes it
    /// must wait for there ([`Mark`]).
    Project {
        projection: String,
        source: StreamId,
        seq: u64,
        statements: Vec<Statement>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        marks: Vec<Mark>,
        /// The rewrites this batch was projected again for, from the event's new version, while
        /// it waited at the source: applying it writes their fence rows too, so their
        /// [`Message::RewriteProject`] batches are dropped.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        rewritten: Vec<String>,
    },
    /// Rewrite the target instance's history with rewrite `rewrite` and `input`, or delete it
    /// (`$delete`), as `id`: sent by a policy or saga ([`crate::Effects::rewrite`]). Answered
    /// done or failed; while the rewrite runs it stays in its lane, counting no attempt.
    Rewrite { rewrite: String, input: Json, id: String },
    /// What a projection's [`crate::RewriteOf`] handler runs to fix what it made of event `seq`
    /// of `source`, which rewrite `rewrite` changed or dropped, for its database. Applied once,
    /// fenced by `(projection, source, seq, rewrite)`: `rewrite` is the rewrite's id, or one id
    /// every delete shares, since an event is deleted once.
    RewriteProject {
        projection: String,
        source: StreamId,
        seq: u64,
        rewrite: String,
        statements: Vec<Statement>,
        /// What the handler was given, so a build with a fixed handler makes the statements again
        /// for a batch the database refused. `None` from a build before this field, or for a
        /// batch that would be too large with it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        made_from: Option<MadeFrom>,
    },
    /// Event `event` of `source`, as stored, for handler projection `projection`'s store
    /// ([`crate::Handler`]): its lane hands it to the Worker's handler, at least once, in order.
    Sink { projection: String, source: StreamId, event: StoredEvent },
    /// Rewrite `rewrite` changed or dropped event `seq` of `source` after it was sent to handler
    /// projection `projection`: the handler hears `old` and `new` (`None`: dropped, or deleted),
    /// in order with the stream's other entries.
    RewriteSink {
        projection: String,
        source: StreamId,
        seq: u64,
        rewrite: String,
        old: StoredEvent,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        new: Option<StoredEvent>,
    },
    /// A source's report to a projection's status object ([`crate::ObjectKind::Projection`]):
    /// what became of its lane to the projection.
    Lane { projection: String, source: StreamId, lane: String, event: LaneEvent, at: Millis },
    /// Event `seq` of `source` was dead-lettered on its way to this lane's target (a view key,
    /// or `projection`'s database): what waits on it is dead-lettered too, not applied out of
    /// order. `error` says where the reason is, not what it is: the reason can quote the event,
    /// and only the source keeps it, where a rewrite of the event finds it.
    Skipped {
        source: StreamId,
        seq: u64,
        error: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        projection: Option<String>,
    },
    /// Backfill's own messages, between aggregates, directory nodes and runs. Domain code never
    /// sees them.
    Control { control: Control },
    /// A saga's timer `key` fired: a local step of the saga ([`crate::Saga::on_timeout`]).
    Timeout { key: String },
    /// What became of a command a saga sent: a local step of the saga ([`crate::SagaSends`]).
    Outcome { command: String, payload: Json, outcome: Outcome },
    /// The outcome of decision attempt `tx`, from its primary to a participant
    /// ([`crate::Decision`]): apply the part it prepared, or let it go.
    Decided { tx: String, committed: bool },
    /// Rewrite `rewrite` of `source` changed events this view key was sent ([`crate::Rewrite`]):
    /// the key patches its copies of them and refolds. Sent with each step that changed some,
    /// then once more with `done` when the rewrite has no more to say to the key.
    Rewritten {
        source: StreamId,
        /// The rewrite's id.
        rewrite: String,
        /// One more than the source's rewrites before this one: history the source answered
        /// with a smaller count predates the rewrite.
        ordinal: u64,
        /// The new versions of the changed events, dropped events included.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        entries: Vec<StoredEvent>,
        /// A delete: every event of `source` up to here is dropped.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dropped_through: Option<u64>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        done: bool,
    },
    /// Rewrite `name` ran on `source` with `input`, or a delete did (`$delete`), after `source`
    /// removed its events through `through` ([`crate::Compaction`]): it cannot say what became of
    /// each one, so whoever holds copies of them applies the rewrite to its own. Sent to a view
    /// key, a handler projection's store, and the compaction's keeper.
    ///
    /// A message of its own, not a field of [`Message::Rewritten`]: a build that does not know it
    /// refuses it, and it is sent again, where an unknown field would be passed over in silence.
    Recall {
        source: StreamId,
        /// The rewrite's id.
        rewrite: String,
        /// As in [`Message::Rewritten`].
        ordinal: u64,
        /// The rewrite's name.
        name: String,
        input: Json,
        through: u64,
    },
}

/// How the aggregate answered a command a saga sent ([`Message::Outcome`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Outcome {
    /// Accepted with `reply`; what it recorded is stamped up to `hlc`, and the saga's next
    /// commands are stamped after it.
    Accepted {
        reply: Json,
        #[serde(default, skip_serializing_if = "is_zero")]
        hlc: u64,
        /// The view keys and projections the command's events reached: the saga's next
        /// commands wait for them.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        marks: Vec<Mark>,
    },
    Rejected {
        rejection: Json,
    },
}

/// Backfill's messages ([`Message::Control`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Control {
    /// An aggregate instance, for a directory node to list. `moved` when a node that split hands
    /// it down to a child, having sent it the passes that went by. `holding`: the merge targets a
    /// new instance holds its deliveries for, until its leaf knows their barrier has passed.
    /// `since`: when the instance was first written, 0 when unknown. A node that announces itself
    /// ([`Control::Occupied`]) passes on the oldest it lists.
    List {
        id: String,
        moved: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        holding: Vec<Plan>,
        #[serde(default, skip_serializing_if = "is_zero")]
        since: u64,
    },
    /// A directory node at `path` holds something, the oldest of it first written at `since`
    /// (0: unknown). Sent to its parent the first time, and again whenever `since` gets older.
    /// The parent stops skipping it, and replays to it each pass it skipped that an instance
    /// first written at `since` could need: of a rewrite run, also one it answered empty.
    Occupied { path: String, since: u64 },
    /// Pass `pass` of `target`'s run, sent down the directory to every instance; `from` is
    /// where to report. A `go` pass follows a merge target's discovery: the barrier has passed.
    /// A rewrite run's pass carries the rewrite's `input` ([`Plan::input`]).
    Pass {
        target: String,
        pass: u64,
        from: String,
        #[serde(default, skip_serializing_if = "is_false")]
        go: bool,
        #[serde(default, skip_serializing_if = "Json::is_null")]
        input: Json,
        /// When the pass was served, set only on a pass sent after the fact: a leaf poking an
        /// instance listed after it served the pass, or a node replaying a pass to a child it
        /// skipped. A rewrite run skips an instance whose history all came later (by more than
        /// the clock-drift allowance): it holds nothing from before the run.
        #[serde(default, skip_serializing_if = "is_zero")]
        served: u64,
    },
    /// Stop late listings for this rewrite run and close its directory subtree.
    Close { target: String, from: String },
    /// The directory subtree rooted at `from` no longer holds the run's input.
    Closed { target: String, from: String },
    /// A pass done at and below `from`, sent up.
    Report { report: Report },
    /// Start `plan`'s run if absent ([`Joiner`] says who asks).
    Begin { plan: Plan, by: Joiner },
    /// The run of `target` has passed its barrier: a holding instance releases the deliveries it
    /// held, sends `Go` to the keys it fed, and turns live. From a run to a leaf or a source, and
    /// from a leaf to the instances it lists.
    Settled { target: String },
    /// History a lagging source pushes to a merge target's key, before its barrier.
    Feed { source: StreamId, event: StoredEvent },
    /// The end of `source`'s feed to a key: its history runs through `until`, and if
    /// `more_after` is set, the key must pull what follows that `seq`.
    FeedEnd { source: StreamId, until: u64, more_after: Option<u64> },
    /// The barrier has passed for `source`: the key may merge, and answers `Merged` once done.
    Go { source: StreamId },
    /// Key `key` of `target` has merged every feed's history.
    Merged { target: String, key: String },
    /// Key `key` has more feeds than the hot-key threshold.
    Hot { key: String, feeds: u64 },
}

/// Who sends a run [`Control::Begin`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Joiner {
    /// The admin route: another pass over a complete run.
    Admin,
    /// A source that found the target lagging: the run waits for its report.
    Source(String),
    /// A leaf listing a new instance that holds for the target, with no pass of the run seen:
    /// answered `Settled` once the run's barrier has passed.
    Leaf(String),
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// What a pass found at and below an object ([`Control::Report`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub target: String,
    pub pass: u64,
    /// The object reporting.
    pub from: String,
    pub counts: Counts,
    /// A rewrite run's failed instances at and below `from`, the first
    /// [`MAX_RUN_FAILURES`] by id.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<RunFailure>,
    /// Nothing at or below `from` took part: a directory node that sent the pass to no one. Its
    /// parent skips it from then on, until it announces itself ([`Control::Occupied`]).
    #[serde(default, skip_serializing_if = "is_false")]
    pub empty: bool,
}

/// The most failures a report carries, and a rewrite run's status lists.
pub const MAX_RUN_FAILURES: usize = 20;

/// An instance whose rewrite failed during a run, and why ([`Report::failures`]).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RunFailure {
    /// The instance's id.
    pub id: String,
    /// Why, in fixed words: a run keeps its failures for good, and the error itself can quote an
    /// event. The same rewrite of the instance alone answers with it.
    pub error: String,
}

/// A pass's counts, summed up the directory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    /// Instances that reported.
    pub sources: u64,
    /// Events their discovery routed to the target; for a rewrite run, the events their
    /// rewrites changed.
    pub events: u64,
    /// Keys of a merge target their discovery fed.
    #[serde(default)]
    pub keys: u64,
    /// For a rewrite run, the instances whose rewrite failed.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub failed: u64,
}

impl Counts {
    pub fn add(&mut self, other: Counts) {
        self.sources = self.sources.saturating_add(other.sources);
        self.events = self.events.saturating_add(other.events);
        self.keys = self.keys.saturating_add(other.keys);
        self.failed = self.failed.saturating_add(other.failed);
    }
}

/// What a run walks the directory for: a route target, its path, and the aggregate types that
/// feed it ([`crate::Model::plan`]); or a rewrite of one aggregate type, with its input
/// ([`crate::Model::rewrite_plan`]). A run refuses a `Begin` with another plan: the consumer
/// changed under the same name and must be renamed, or the rewrite was given other input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub target: String,
    pub path: Path,
    pub aggregates: Vec<String>,
    /// A rewrite run's input, the same for every instance.
    #[serde(default, skip_serializing_if = "Json::is_null")]
    pub input: Json,
    /// The fingerprint of the input a kept plan no longer holds ([`Plan::kept`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_print: Option<String>,
}

impl Plan {
    /// The plan as its run keeps it: a rewrite's input replaced by its fingerprint
    /// ([`crate::input_fingerprint`]), so the run refuses other input without holding the input.
    /// A kept plan is kept as it is.
    pub fn kept(&self) -> Self {
        if self.input.is_null() {
            return self.clone();
        }
        Self {
            input: Json::Null,
            input_print: Some(crate::input_fingerprint(&self.input)),
            ..self.clone()
        }
    }
}

/// Where an outbox message goes: an object of the model, one of the Worker's bindings, or a
/// handler projection's store, reached through the Worker's handler.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Target {
    Object(Address),
    Binding {
        kind: BindingKind,
        name: String,
    },
    /// Handler projection `0`'s store ([`crate::Handler`]): lane `sink:{0}`.
    Sink(String),
    /// What keeps the events compaction `0` removed ([`crate::Compaction`]): lane `keeper:{0}`.
    Keeper(String),
}

impl Target {
    pub fn queue(name: impl Into<String>) -> Self {
        Self::Binding { kind: BindingKind::Queue, name: name.into() }
    }

    pub fn d1(name: impl Into<String>) -> Self {
        Self::Binding { kind: BindingKind::D1, name: name.into() }
    }

    /// A Postgres database's Hyperdrive binding: lane `pg:{name}`.
    pub fn pg(name: impl Into<String>) -> Self {
        Self::Binding { kind: BindingKind::Hyperdrive, name: name.into() }
    }

    /// The object, if this is one.
    pub fn object(&self) -> Option<&Address> {
        match self {
            Self::Object(address) => Some(address),
            Self::Binding { .. } | Self::Sink(_) | Self::Keeper(_) => None,
        }
    }

    /// Whether this is a projection's database or store: a `d1:`, `pg:` or `sink:` lane.
    pub fn is_projection(&self) -> bool {
        matches!(
            self,
            Self::Sink(_) | Self::Binding { kind: BindingKind::D1 | BindingKind::Hyperdrive, .. }
        )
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
            Self::Binding { kind: BindingKind::Hyperdrive, name } => write!(f, "pg:{name}"),
            Self::Sink(projection) => write!(f, "sink:{projection}"),
            Self::Keeper(compaction) => write!(f, "keeper:{compaction}"),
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

/// What became of a source's lane to a projection ([`Message::Lane`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum LaneEvent {
    /// A handler's entry ran out of attempts: dead-lettered, it stays, and the lane waits behind
    /// it until it is replayed or skipped.
    Stopped { seq: u64, error: String },
    /// A stopped lane was replayed or skipped.
    Resumed,
    /// The source has observed an outage since its first unavailable answer at `since`.
    Outage { since: Millis },
    /// A batch applied after a reported outage.
    Recovered,
    /// Dead letters in a row opened a `d1:` or `pg:` lane's breaker.
    BreakerOpened { error: String },
    /// A batch applied.
    BreakerClosed,
}

/// A timer staged in the same transaction as the commit or reaction that scheduled it: at
/// `when`, `outgoing` is delivered. Its key names it within its object, so scheduling the key
/// again replaces it and cancelling the key removes it.
#[derive(Debug, Clone, PartialEq)]
pub struct Timer {
    pub key: String,
    pub when: When,
    pub outgoing: Outgoing,
}

/// A change to an object's timers, applied in order ([`Reaction::timers`], [`Commit::timers`]).
#[derive(Debug, Clone, PartialEq)]
pub enum TimerOp {
    Schedule(Box<Timer>),
    Cancel(String),
}

/// What a consumer's key made of one event: messages to send, and changes to its timers.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Reaction {
    pub outbox: Vec<Outgoing>,
    pub timers: Vec<TimerOp>,
    /// Marks dropped to keep a message under [`MAX_MARKS`] (a saga's set). Platforms log it.
    pub dropped_marks: usize,
}

impl Outgoing {
    /// The route this delivery belongs to ([`Route::target`]): `view:{Name}` for a view's,
    /// `projection:{Name}` for a projection's, `None` for a policy's or a command.
    pub fn route(&self) -> Option<String> {
        match (&self.target, &self.message) {
            (_, Message::Project { projection, .. } | Message::Sink { projection, .. }) => {
                Some(Route::projection(projection))
            }
            (Target::Object(address), Message::Event { .. }) if address.kind.folds_view() => {
                Some(Route::view(&address.name))
            }
            _ => None,
        }
    }
}

/// How backfill brings a consumer up to date with history it missed ([`Route`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Path {
    /// Each key is fed by one source: a view declared
    /// [`keyed_by_source`](crate::ViewBuilder::keyed_by_source), or a projection. The source
    /// sends its history down its own lane, then switches the route to live.
    Stream,
    /// A key may be fed by several sources: their histories are merged at the key in stamp
    /// order.
    Merge,
}

/// A view or projection an aggregate delivers to, which backfill can bring up to date. Policies
/// have none: they act on new events only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Route {
    /// `view:{Name}` or `projection:{Name}`.
    pub target: String,
    pub path: Path,
    /// A projection's lane: its database's binding (`d1:{NAME}`, `pg:{NAME}`), or its store
    /// (`sink:{Name}`).
    pub lane: Option<Target>,
    /// Whether deliveries to it carry marks and wait for their causes: views and projections
    /// are ordered unless declared `unordered()`; a view keyed by source needs no marks.
    pub ordered: bool,
}

impl Route {
    pub fn view(name: &str) -> String {
        format!("view:{name}")
    }

    pub fn projection(name: &str) -> String {
        format!("projection:{name}")
    }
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
    /// The decision recording these events, for [`AggregateKit::part`]: each event keeps it.
    pub decision: Option<&'a DecisionTag>,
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
    /// Timers `decide` scheduled for this instance ([`crate::Cx::schedule_self`]).
    pub timers: Vec<TimerOp>,
    /// `decide` forgot this instance's own subject ([`crate::Cx::forget_self`]): the host
    /// tombstones its key in this commit.
    pub forget_self: bool,
    /// Marks dropped to keep a message under [`MAX_MARKS`]: what was dropped is no longer
    /// waited for. Platforms log it.
    pub dropped_marks: usize,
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
    /// A decision's part on this instance ([`crate::Decision`]): its events, decided by the
    /// decision, evolved and fanned out as a command's are, to policies and sagas too. Reply is
    /// `null`; `stored_as` is ignored.
    fn part(&self, input: RecordInput<'_>) -> Result<Commit, KitError>;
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
    /// The views and projections this aggregate delivers to, by target.
    fn routes(&self) -> Vec<Route>;
    /// What `event`, of instance `id` and at its current revision ([`Self::upcast`]), delivers
    /// to route `target` alone: exactly what the commit that stored it would have sent there.
    /// Backfill routes history with it.
    fn route(&self, target: &str, id: &str, event: &StoredEvent)
    -> Result<Vec<Outgoing>, KitError>;
    /// Whether an instance may be deleted ([`crate::AggregateBuilder::deletable`]).
    fn deletable(&self) -> bool;
    /// The view keys `event` of instance `id` reaches, as mark targets (`view:{View}/{key}`),
    /// sorted: those of every view of the aggregate, ordered or not. None for a dropped event.
    fn view_keys(&self, id: &str, event: &StoredEvent) -> Result<Vec<String>, KitError>;
    /// What each projection of the aggregate runs to fix what it projected of `old`, now `new`
    /// (`None`, or a dropped event: dropped or deleted), by its [`crate::RewriteOf`] handler.
    /// Nothing for an `old` already dropped, and nothing from a handler that adds no statements.
    fn rewrite_projections(
        &self,
        id: &str,
        old: &StoredEvent,
        new: Option<&StoredEvent>,
    ) -> Result<Vec<crate::RewriteSql>, KitError>;
    /// What SQL projection `projection` alone runs of [`AggregateKit::rewrite_projections`].
    /// `None` if it does not read this aggregate, or adds no statements.
    fn rewrite_projection(
        &self,
        projection: &str,
        id: &str,
        old: &StoredEvent,
        new: Option<&StoredEvent>,
    ) -> Result<Option<crate::RewriteSql>, KitError>;
    /// What SQL projection `projection` runs to apply `what` to the rows it made of instance
    /// `id`'s events at or below `through`, which the instance no longer holds
    /// ([`crate::RecallOf`]). `None` if it does not read this aggregate, or adds no statements.
    fn recall_projection(
        &self,
        projection: &str,
        id: &str,
        through: u64,
        what: &crate::Recalled<'_>,
    ) -> Result<Option<crate::RewriteSql>, KitError>;
    /// The handler projections reading this aggregate ([`crate::Handler`]), by name.
    fn handlers(&self) -> Vec<&'static str>;

    /// The projections reading this aggregate whose lane is `lane` (`d1:NAME`, `pg:NAME` or
    /// `sink:NAME`).
    fn lane_projections(&self, lane: &str) -> Vec<&'static str>;

    /// The lane this aggregate's events take to `projection`, if it reads this aggregate.
    fn projection_lane(&self, projection: &str) -> Option<String>;
}

/// A view, a policy or a saga, erased to JSON.
pub trait ConsumerKit: Send + Sync {
    fn kind(&self) -> ObjectKind;
    fn name(&self) -> &'static str;
    fn rev(&self) -> u32;
    /// Aggregates this consumer reads.
    fn sources(&self) -> Vec<&'static str>;
    /// Initial state for a key (`null` for policies and sagas).
    fn initial(&self, key: &str) -> Result<Json, KitError>;
    /// Apply one event to one key: views update `state`; policies return commands to send and
    /// timers to schedule or cancel; sagas do both ([`crate::SagaRecord`] is their state). An
    /// error or a panic leaves `state` as it was.
    fn apply(
        &self,
        key: &str,
        state: &mut Json,
        source: &StreamId,
        event: &StoredEvent,
        marks: &[Mark],
    ) -> Result<Reaction, KitError>;

    /// Split views: the state of `key`, from its partitions' ([`crate::Combine`]).
    fn combine(&self, key: &str, parts: &[Json]) -> Result<Json, KitError> {
        let _ = (key, parts);
        Err(KitError::NotSplit { view: self.name().into() })
    }

    /// Sagas: the outcome of `command` (sent with `payload`) reached saga `key`. Its sends are
    /// stamped after `hlc`. Ignored by a saga that is finished.
    fn outcome(
        &self,
        key: &str,
        state: &mut Json,
        command: &str,
        payload: &Json,
        outcome: &Outcome,
        hlc: u64,
    ) -> Result<Reaction, KitError> {
        let _ = (key, state, payload, outcome, hlc);
        Err(KitError::UnknownOutcome { saga: self.name().into(), command: command.into() })
    }

    /// Sagas: timer `timer` of saga `key` fired. Ignored by a saga that is finished.
    fn timeout(
        &self,
        key: &str,
        state: &mut Json,
        timer: &str,
        hlc: u64,
    ) -> Result<Reaction, KitError> {
        let _ = (key, state, timer, hlc);
        Ok(Reaction::default())
    }

    /// Sagas: how long a finished saga stays readable ([`crate::Saga::retention`]).
    fn retention(&self) -> Option<Millis> {
        None
    }
}
