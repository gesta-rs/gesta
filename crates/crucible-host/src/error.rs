use crucible_core::{CommandIdError, KitError, Millis};

use crate::SqlError;

/// How long a sender waits before retrying an object whose storage is full.
pub const STORAGE_FULL_RETRY: Millis = 30_000;
/// How long a sender waits before retrying an object that is refolding its state.
pub const REFOLDING_RETRY: Millis = 5_000;

/// Why an object could not process a request. The platform rolls the transaction back.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HostError {
    #[error("storage: {0}")]
    Sql(#[from] SqlError),
    #[error(transparent)]
    Kit(#[from] KitError),
    #[error("{0} is not part of this model")]
    UnknownObject(String),
    #[error("storage belongs to {found}, not {expected}")]
    Identity { expected: String, found: String },
    #[error("storage schema {found} is newer than this code supports ({supported})")]
    SchemaTooNew { found: u32, supported: u32 },
    #[error("version conflict: expected version {expected}")]
    Conflict { expected: u64 },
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
    #[error("corrupt storage: {0}")]
    Corrupt(String),
    #[error("panicked: {0}")]
    Panicked(String),
}

impl HostError {
    /// Whether retrying the same delivery could succeed. Domain code is deterministic, so decode
    /// errors and panics are not retried: they go straight to the dead-letter table.
    pub fn retryable(&self) -> bool {
        matches!(self, HostError::Sql(_) | HostError::Conflict { .. } | HostError::Archive(_))
            || self.defer().is_some()
    }

    /// For refusals that mean "not yet" rather than "failed": how long to wait before trying
    /// again. Senders retry these without counting an attempt, so they never dead-letter.
    pub fn defer(&self) -> Option<Millis> {
        match self {
            HostError::StorageFull { .. } => Some(STORAGE_FULL_RETRY),
            HostError::Refolding { .. } => Some(REFOLDING_RETRY),
            _ => None,
        }
    }

    pub(crate) fn corrupt(what: impl std::fmt::Display) -> Self {
        HostError::Corrupt(what.to_string())
    }
}
