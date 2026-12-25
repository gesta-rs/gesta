use gesta_core::{CommandIdError, KitError, Millis, ObjectNameTooLong, SealedError};

use crate::vault::VaultError;

use crate::SqlError;

/// How long a sender waits before retrying an object whose storage is full.
pub const STORAGE_FULL_RETRY: Millis = 30_000;
/// How long a sender waits before retrying an object that is refolding its state.
pub const REFOLDING_RETRY: Millis = 5_000;
/// How long a sender waits before retrying an instance that is rewriting its history.
pub const REWRITING_RETRY: Millis = 5_000;
/// How long a sender waits before retrying an object whose build does not know a consumer yet: a
/// backfill's target, or one a rewrite has to tell (a rollout in progress, or a rollback).
pub const BUILD_RETRY: Millis = 30_000;
/// How long a sender waits before trying a held instance again ([`HostError::Held`]), or a
/// decision whose attempt is still held ([`HostError::Pending`]).
pub const HELD_RETRY: Millis = 1_000;
/// How long a client waits before opening a watch again after [`HostError::TooManyWatchers`].
pub const WATCH_RETRY: Millis = 1_000;

/// Why an object could not process a request. The platform rolls the transaction back.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HostError {
    #[error("storage: {0}")]
    Sql(#[from] SqlError),
    #[error(transparent)]
    Kit(#[from] KitError),
    #[error("{0} is not part of this model")]
    UnknownObject(String),
    /// The object's own name is over [`gesta_core::MAX_OBJECT_NAME_LEN`] bytes: no platform
    /// can address it, so it is refused before anything is read or written. A commit that would
    /// send a message to such an object fails with [`HostError::TooLarge`] instead.
    #[error(transparent)]
    ObjectNameTooLong(#[from] ObjectNameTooLong),
    #[error("storage belongs to {found}, not {expected}")]
    Identity { expected: String, found: String },
    #[error("storage schema {found} is newer than this code supports ({supported})")]
    SchemaTooNew { found: u32, supported: u32 },
    #[error("version conflict: expected version {expected}")]
    Conflict { expected: u64 },
    #[error("invalid consistency token")]
    InvalidToken,
    #[error("invalid consistency token key configuration")]
    TokenConfiguration,
    #[error("the holder must register before creating a key")]
    RegistrationRequired,
    #[error("vault rotation conflicts with the current run or root")]
    RotationConflict,
    #[error("invalid command id: {0}")]
    InvalidCommandId(#[from] CommandIdError),
    #[error("command id {command_id} was already used for a different command")]
    CommandIdReused { command_id: String },
    #[error("{what} is {bytes} bytes, over the {limit}-byte limit")]
    TooLarge { what: String, bytes: usize, limit: usize },
    #[error(
        "the command's causal stamp is {ahead} ms ahead of this object's clock (at most {limit} ms)"
    )]
    ClockDrift { ahead: u64, limit: u64 },
    /// A read of a projection after a token that names more of its streams than one read asks
    /// ([`crate::MAX_PROJECTED_STREAMS`]).
    #[error(
        "a read of projection {projection} after this token asks {streams} streams (at most {limit}): read after fewer receipts at a time"
    )]
    TooManyStreams { projection: String, streams: usize, limit: usize },
    /// A client's command carries more marks than a token can ([`gesta_core::MAX_MARKS`]).
    #[error("the command carries {marks} marks (at most {limit})")]
    TooManyMarks { marks: usize, limit: usize },
    #[error(
        "storage is full: {size} bytes used of a {budget}-byte budget (old history must be archived first)"
    )]
    StorageFull { size: u64, budget: u64 },
    /// The object's state is being rebuilt from its history after a `STATE_REV` (or view
    /// `REV`) change, too long a history to refold within one request. Senders retry later
    /// without counting attempts.
    #[error("refolding state: {through} of {of} folded")]
    Refolding { through: u64, of: u64 },
    /// A sealed segment could not be read back: missing, unreadable, or not matching its
    /// checksum. Retried (an archive may be briefly unavailable), never skipped.
    #[error("{0}")]
    Archive(String),
    #[error("{object} cannot accept {message}")]
    WrongMessage { object: String, message: &'static str },
    /// A backfill message names a target this object's build does not route to: an older
    /// build, during a rollout. Senders retry later without counting attempts.
    #[error("{object} does not route to {target} in this build")]
    UnknownTarget { object: String, target: String },
    /// A backfill run was asked to start with another plan than the one it has: the consumer
    /// changed under the same name. Rename it to rebuild it.
    #[error("the run of {target} has another plan: rename the consumer to rebuild it")]
    PlanChanged { target: String },
    #[error("only a completed rewrite run can be closed")]
    RunNotComplete,
    #[error("invalid rewrite name")]
    InvalidRewriteName,
    #[error("lane {lane} is not stopped")]
    NotStopped { lane: String },
    #[error("corrupt storage: {0}")]
    Corrupt(String),
    #[error("panicked: {0}")]
    Panicked(String),
    /// The call committed, but only after creating every table: the named table was missing,
    /// written before its group was created. A bug. gesta-memory answers it; the Durable Object
    /// host logs it ([`crate::Object::take_healed`]).
    #[error("{object} created every table: {table} was missing")]
    Healed { object: String, table: String },
    /// A typed call's command did not encode, or its answer did not decode as the caller's
    /// types ([`crate::DomainExt`]).
    #[error(transparent)]
    Codec(#[from] crate::CodecError),
    /// A sealed value in a command is malformed, names a bad subject, or takes a form only the
    /// object writes (`o:` subjects, `forgotten`).
    #[error(transparent)]
    Sealed(#[from] SealedError),
    /// A command's plain sealed values name more subjects than [`crate::Limits::max_subjects`].
    #[error("the command seals under {subjects} subjects (at most {limit})")]
    TooManySubjects { subjects: usize, limit: usize },
    /// A command carries a plain sealed value, and the model declares no vault.
    #[error("the model has no vault: it cannot seal values")]
    NoVault,
    /// A command seals under a subject that was forgotten. Nothing seals under it again.
    #[error("subject {subject} was forgotten")]
    Forgotten { subject: String },
    /// The command was applied, and a delete of the instance then blanked its receipt: its reply
    /// is gone. Nothing is applied again. Answered until the receipt's retention window ends.
    #[error("command {command_id} was applied, and a delete then removed its receipt")]
    ReceiptDeleted { command_id: String },
    /// A commit would store or send a plain sealed value: domain code built `Sealed::to` or
    /// `Sealed::own` itself. Only commands carry plaintext. Nothing is written.
    #[error("{what} holds a plain sealed value: only commands may carry plaintext")]
    Unsealed { what: String },
    /// A key did not unwrap, or no random bytes could be made.
    #[error(transparent)]
    Vault(#[from] VaultError),
    /// The vault's root keys are not loaded, or a subject's key could not be fetched. Retried.
    #[error("the vault is unavailable: {0}")]
    VaultUnavailable(String),
    /// The instance takes part in a decision that is not decided yet: it refuses commands, reads
    /// and prepares of other decisions until it is.
    #[error("{object} is held by a decision")]
    Held { object: String },
    /// The instance is rewriting its history ([`crate::RewriteRequest`]): it refuses commands,
    /// decisions and records until the rewrite ends. Senders retry later without counting
    /// attempts.
    #[error(
        "{object} is rewriting its history: {changed} events changed, through version {through}"
    )]
    Rewriting { object: String, changed: u64, through: u64 },
    /// A rewrite or delete of the instance, on a build that cannot tell `consumer` (`view:{View}`
    /// or `projection:{Name}`): it was sent events of this instance, and the build does not
    /// declare that it reads them. Nothing was changed or recorded. Senders retry later without
    /// counting attempts, until a build declares the consumer again or the model retires it
    /// ([`gesta_core::ModelBuilder::retire`]).
    #[error(
        "{object} cannot be rewritten or deleted yet: {consumer} may hold copies of its events, and this build does not declare it: declare it again, or retire it"
    )]
    Undeclared { object: String, consumer: String },
    /// The decision's attempt is held and not yet decided: send it again for the receipt.
    #[error("decision {command_id} is not decided yet")]
    Pending { command_id: String },
    /// Every attempt met a held or changed instance.
    #[error("decision {command_id} met a held or changed instance in each of {attempts} attempts")]
    Contended { command_id: String, attempts: u32 },
    #[error("the decision involves {participants} instances (at most {limit})")]
    TooManyParticipants { participants: usize, limit: usize },
    /// A watch's mode, cursor or token cannot be used ([`crate::watch`]).
    #[error("{0}")]
    BadWatch(String),
    /// Only view keys and aggregate instances can be watched, and a split view's key only by its
    /// state.
    #[error(
        "{0} cannot be watched: only view keys and aggregate instances can, and a split view's \
         key only by its state"
    )]
    NotWatchable(String),
    /// The object holds [`crate::Limits::watch_max_sockets`] sockets already.
    #[error("{object} has {limit} watchers, its most")]
    TooManyWatchers { object: String, limit: usize },
    /// A partition or a root of a split view was reached under another number of partitions than
    /// it recorded at its first write ([`gesta_core::ViewBuilder::split`]).
    #[error("{object} is split into {recorded} partitions, not {found}: the number is fixed")]
    SplitChanged { object: String, recorded: u32, found: u32 },
    /// A view was split, or no longer is, after its first deploy: the key holds events of its
    /// own, or its partitions' reports.
    #[error("{object} {problem}: a view is split from its first deploy, for good")]
    NotSplit { object: String, problem: &'static str },
    /// Another object did not answer, or answered something that is not an answer.
    #[error("{object} did not answer: {error}")]
    Unreachable { object: String, error: String },
    /// Another object answered an error, passed on as it answered it: a decision's participant
    /// refolding, say, answers its own status and wait.
    #[error("{object}: {error}")]
    Answered { object: String, status: u16, error: String, retryable: bool, defer: Option<Millis> },
}

impl HostError {
    /// The HTTP status an object answers this error with. Every platform maps errors with this,
    /// so the conformance suite can compare them.
    pub fn status(&self) -> u16 {
        match self {
            HostError::Answered { status, .. } => *status,
            HostError::InvalidToken
            | HostError::InvalidRewriteName
            | HostError::InvalidCommandId(_)
            | HostError::ObjectNameTooLong(_)
            | HostError::ClockDrift { .. }
            | HostError::TooManyMarks { .. }
            | HostError::TooManyStreams { .. }
            | HostError::WrongMessage { .. }
            | HostError::Sealed(_)
            | HostError::TooManySubjects { .. }
            | HostError::NoVault
            | HostError::TooManyParticipants { .. }
            | HostError::BadWatch(_)
            | HostError::Kit(
                KitError::Decode { .. }
                | KitError::UnknownCommand { .. }
                | KitError::UnknownRewrite { .. }
                | KitError::BadRun { .. },
            ) => 400,
            HostError::UnknownObject(_) | HostError::NotWatchable(_) => 404,
            HostError::Forgotten { .. } | HostError::ReceiptDeleted { .. } => 410,
            HostError::Conflict { .. }
            | HostError::RotationConflict
            | HostError::CommandIdReused { .. }
            | HostError::PlanChanged { .. }
            | HostError::SplitChanged { .. }
            | HostError::NotSplit { .. }
            | HostError::RunNotComplete
            | HostError::NotStopped { .. } => 409,
            HostError::TooLarge { .. } => 413,
            HostError::Kit(KitError::CompactionLossy { .. }) => 422,
            HostError::StorageFull { .. } => 507,
            HostError::Sql(_)
            | HostError::RegistrationRequired
            | HostError::Archive(_)
            | HostError::Refolding { .. }
            | HostError::UnknownTarget { .. }
            | HostError::VaultUnavailable(_)
            | HostError::Held { .. }
            | HostError::Rewriting { .. }
            | HostError::Undeclared { .. }
            | HostError::Pending { .. }
            | HostError::Contended { .. }
            | HostError::TooManyWatchers { .. }
            | HostError::Unreachable { .. } => 503,
            HostError::Kit(_)
            | HostError::TokenConfiguration
            | HostError::Identity { .. }
            | HostError::SchemaTooNew { .. }
            | HostError::Corrupt(_)
            | HostError::Codec(_)
            | HostError::Unsealed { .. }
            | HostError::Vault(_)
            | HostError::Panicked(_)
            | HostError::Healed { .. } => 500,
        }
    }

    /// Whether retrying the same delivery could succeed. Domain code is deterministic, so decode
    /// errors and panics are not retried: they go straight to the dead-letter table.
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            HostError::Sql(_)
                | HostError::Conflict { .. }
                | HostError::Archive(_)
                | HostError::VaultUnavailable(_)
                | HostError::Pending { .. }
                | HostError::Contended { .. }
                | HostError::Unreachable { .. }
        ) || matches!(self, HostError::Answered { retryable: true, .. })
            || self.defer().is_some()
    }

    /// For refusals that mean "not yet" rather than "failed": how long to wait before trying
    /// again. Senders retry these without counting an attempt, so they never dead-letter.
    pub fn defer(&self) -> Option<Millis> {
        match self {
            HostError::StorageFull { .. } => Some(STORAGE_FULL_RETRY),
            HostError::Refolding { .. } => Some(REFOLDING_RETRY),
            HostError::Rewriting { .. } => Some(REWRITING_RETRY),
            HostError::UnknownTarget { .. }
            | HostError::Undeclared { .. }
            | HostError::RegistrationRequired => Some(BUILD_RETRY),
            HostError::Held { .. } | HostError::Pending { .. } => Some(HELD_RETRY),
            HostError::TooManyWatchers { .. } => Some(WATCH_RETRY),
            HostError::Answered { defer, .. } => *defer,
            _ => None,
        }
    }

    pub(crate) fn corrupt(what: impl std::fmt::Display) -> Self {
        HostError::Corrupt(what.to_string())
    }
}

impl crate::DomainError for HostError {
    fn status(&self) -> u16 {
        HostError::status(self)
    }

    fn retryable(&self) -> bool {
        HostError::retryable(self)
    }

    fn defer(&self) -> Option<Millis> {
        HostError::defer(self)
    }
}

/// What a caught panic said.
pub fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(text) = panic.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = panic.downcast_ref::<String>() {
        text.clone()
    } else {
        "non-string panic".to_string()
    }
}
