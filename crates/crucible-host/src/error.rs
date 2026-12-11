use crucible_core::{CommandIdError, KitError};

use crate::SqlError;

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
        matches!(self, HostError::Sql(_) | HostError::Conflict { .. })
    }

    pub(crate) fn corrupt(what: impl std::fmt::Display) -> Self {
        HostError::Corrupt(what.to_string())
    }
}
