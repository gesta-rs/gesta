use std::fmt;

use crate::{BindingKind, ObjectKind};

/// Why a caller's command id was refused (see [`crate::check_command_id`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CommandIdError {
    #[error("command id is empty")]
    Empty,
    #[error("command id is {0} bytes, over the 128-byte limit")]
    TooLong(usize),
    #[error("command id must be printable ASCII without spaces")]
    BadCharacter,
    #[error("command ids starting with `~` are reserved for ids the framework derives")]
    Reserved,
}

/// An address whose object name is over [`crate::MAX_OBJECT_NAME_LEN`] bytes (see
/// [`crate::Address::check_object_name`]).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "the object name of {address} is {bytes} bytes, over the {limit}-byte limit",
    limit = crate::MAX_OBJECT_NAME_LEN
)]
pub struct ObjectNameTooLong {
    /// The address, `{tag}:{name}/{key}`, its key cut to 40 characters.
    pub address: String,
    /// The object name's length in bytes, the model name included.
    pub bytes: usize,
}

/// A failure inside a kit. Not a domain rejection: rejections are values returned by `decide`.
///
/// A `KitError` means the stored data or the request doesn't fit the model (a bug, a bad request
/// or an unmigrated schema). Hosts surface it as a 4xx/5xx and write nothing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KitError {
    #[error("cannot decode {what}: {error}")]
    Decode { what: String, error: String },
    #[error("cannot encode {what}: {error}")]
    Encode { what: String, error: String },
    #[error("aggregate {aggregate} does not handle command {command}")]
    UnknownCommand { aggregate: String, command: String },
    /// A decision scheduled a command for its own instance ([`crate::Cx::schedule_self`]) that
    /// the aggregate does not handle: a bug in domain code, not in the request.
    #[error("aggregate {aggregate} scheduled {command} for itself, which it does not handle")]
    UnhandledSelfCommand { aggregate: String, command: String },
    #[error("{consumer} does not consume events from {aggregate}")]
    UnknownSource { consumer: String, aggregate: String },
    #[error("policy {policy} sent {command} to {aggregate} without declaring it with .sends()")]
    UndeclaredSend { policy: String, aggregate: String, command: String },
    #[error("saga {saga} sent {command} to {aggregate} without declaring it with .sends()")]
    UndeclaredSagaSend { saga: String, aggregate: String, command: String },
    #[error("saga {saga} heard the outcome of {command}, which it does not send")]
    UnknownOutcome { saga: String, command: String },
    #[error("policy {policy} enqueued to {queue} without declaring it (PolicyBuilder::enqueues)")]
    UndeclaredEnqueue { policy: String, queue: String },
    #[error("projection {projection}: {error}")]
    Projection { projection: String, error: String },
    #[error("cannot upcast {aggregate} event {kind} from rev {from}: {error}")]
    Upcast { aggregate: String, kind: String, from: u32, error: String },
    #[error(
        "{aggregate} event {kind} was stored at rev {stored}, which reads as rev {read}, but the code is at rev {current}{hint}",
        hint = if read > current { " (stored by newer code)" } else { " (no upcaster)" }
    )]
    Revision { aggregate: String, kind: String, stored: u32, read: u32, current: u32 },
    #[error("view {view} is keyed by source, but routed an event of {stream} to key {key:?}")]
    KeyedBySource { view: String, stream: String, key: String },
    #[error(
        "timer key {key:?} is {bytes} bytes: keys are 1 to {limit} bytes",
        limit = crate::MAX_TIMER_KEY_LEN
    )]
    InvalidTimerKey { key: String, bytes: usize },
    #[error(
        "cannot forget {subject:?}: a subject is 1 to {limit} bytes of [A-Za-z0-9._:-]",
        limit = crate::sealed::MAX_SUBJECT_LEN
    )]
    BadSubject { subject: String },
    #[error("decision {decision} recorded on {instance}, which its command does not involve")]
    NotInvolved { decision: String, instance: String },
    #[error(
        "decision {decision} involves {aggregate}, which it does not read (DecisionBuilder::reads)"
    )]
    UndeclaredRead { decision: String, aggregate: String },
    #[error("decision {decision}'s command involves no instance")]
    NothingInvolved { decision: String },
    #[error("{consumer} sent decision {decision} without declaring it with .decides()")]
    UndeclaredDecision { consumer: String, decision: String },
    #[error("no rewrite {rewrite}")]
    UnknownRewrite { rewrite: String },
    #[error("a rewrite run is named by 1 to 64 of [a-z0-9-], not {run:?}")]
    BadRun { run: String },
    #[error(
        "{consumer} sent {rewrite} to {aggregate} without declaring it with .rewrites() or \
         .deletes()"
    )]
    UndeclaredRewrite { consumer: String, aggregate: String, rewrite: String },
    #[error(
        "rewrite {rewrite} moves event {seq} of {stream} from view keys {from:?} to {to:?}: a \
         replacement must reach the view keys its event reached"
    )]
    RewriteMovesEvent {
        rewrite: String,
        stream: String,
        seq: u64,
        from: Vec<String>,
        to: Vec<String>,
    },
    #[error(
        "compaction {compaction} is lossy: folding its roll-up of {stream} at version {version} \
         does not give the state back"
    )]
    CompactionLossy { compaction: String, stream: String, version: u64 },
    #[error("view {view} is not split: it has no partitions to combine")]
    NotSplit { view: String },
}

impl KitError {
    pub(crate) fn decode(what: impl fmt::Display, error: impl fmt::Display) -> Self {
        KitError::Decode { what: what.to_string(), error: error.to_string() }
    }

    pub(crate) fn encode(what: impl fmt::Display, error: impl fmt::Display) -> Self {
        KitError::Encode { what: what.to_string(), error: error.to_string() }
    }
}

/// A problem with the model definition, reported by [`crate::ModelBuilder::build`] (all at once).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DefinitionError {
    #[error("invalid model name {name:?}: {reason}")]
    InvalidModelName { name: String, reason: &'static str },
    #[error("invalid {kind} name {name:?}: {reason}")]
    InvalidName { kind: ObjectKind, name: String, reason: &'static str },
    #[error("invalid command name {name:?} on {aggregate}: {reason}")]
    InvalidCommandName { aggregate: String, name: String, reason: &'static str },
    #[error("{kind} {name} is registered twice")]
    Duplicate { kind: ObjectKind, name: String },
    #[error("aggregate {aggregate} handles no commands")]
    NoCommands { aggregate: String },
    #[error("aggregate {aggregate} registers command {command} twice")]
    DuplicateCommand { aggregate: String, command: String },
    #[error("{kind} {name} consumes no aggregates")]
    NoSources { kind: ObjectKind, name: String },
    #[error("{kind} {name} consumes {aggregate} twice")]
    DuplicateSource { kind: ObjectKind, name: String, aggregate: String },
    #[error("{kind} {name} consumes {aggregate}, which is not registered in the model")]
    UnknownAggregate { kind: ObjectKind, name: String, aggregate: String },
    #[error("policy {policy} declares it sends {command} to {aggregate}, which does not handle it")]
    UnknownSend { policy: String, aggregate: String, command: String },
    #[error("initial state of {kind} {name} does not round-trip through JSON: {error}")]
    InitialState { kind: ObjectKind, name: String, error: String },
    #[error("invalid binding name {name:?} (used by {used_by}): {reason}")]
    InvalidBindingName { name: String, used_by: String, reason: &'static str },
    #[error("binding {name} is used as a {first} and as a {second}")]
    BindingKindConflict { name: String, first: BindingKind, second: BindingKind },
    #[error("projection {name}: {problem}")]
    Projection { name: String, problem: String },
    #[error("aggregate {aggregate}'s events: {problem}")]
    Upcasters { aggregate: String, problem: String },
    #[error(
        "view {view} is keyed by source but reads {aggregates:?}: a key fed by one source reads one aggregate"
    )]
    KeyedBySource { view: String, aggregates: Vec<String> },
    #[error("view {view}: {problem}")]
    HotView { view: String, problem: String },
    #[error("invalid decision name {name:?}: {reason}")]
    InvalidDecisionName { name: String, reason: &'static str },
    #[error("decision {decision} is registered twice")]
    DuplicateDecision { decision: String },
    #[error("decision {decision} reads no aggregates")]
    NoReads { decision: String },
    #[error("decision {decision} reads {aggregate}, which is not registered in the model")]
    UnknownRead { decision: String, aggregate: String },
    #[error("invalid rewrite name {name:?}: {reason}")]
    InvalidRewriteName { name: String, reason: &'static str },
    #[error("rewrite {rewrite} is registered twice")]
    DuplicateRewrite { rewrite: String },
    #[error("rewrite {rewrite} rewrites {aggregate}, which is not registered in the model")]
    UnknownRewriteAggregate { rewrite: String, aggregate: String },
    #[error("{kind} {name} decides {decision}, which is not registered in the model")]
    UnknownDecision { kind: ObjectKind, name: String, decision: String },
    #[error("{kind} {name} rewrites {aggregate} with {rewrite}, which the model does not register")]
    UnknownSentRewrite { kind: ObjectKind, name: String, aggregate: String, rewrite: String },
    #[error("{kind} {name} deletes {aggregate}, which is not declared .deletable()")]
    NotDeletable { kind: ObjectKind, name: String, aggregate: String },
    #[error("compaction {name}: {problem}")]
    Compaction { name: String, problem: String },
    #[error("cannot retire {target}: {problem}")]
    Retire { target: String, problem: &'static str },
}
