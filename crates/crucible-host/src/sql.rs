use serde::{Deserialize, Serialize};

/// A SQLite value. Durable Object SQLite returns numbers as JS doubles, so integer readers also
/// accept integral `Real`s (every integer Crucible stores is far below 2^53).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

/// Largest integer a JS double represents exactly.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

impl SqlValue {
    /// Saturates at `i64::MAX` (unreachable for versions, sequence numbers and timestamps).
    pub fn int(value: u64) -> Self {
        SqlValue::Integer(i64::try_from(value).unwrap_or(i64::MAX))
    }

    pub fn text(value: impl Into<String>) -> Self {
        SqlValue::Text(value.into())
    }

    pub fn as_i64(&self) -> Option<i64> {
        match *self {
            SqlValue::Integer(i) => Some(i),
            SqlValue::Real(f) if f.fract() == 0.0 && f.abs() <= MAX_SAFE_INTEGER => Some(f as i64),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        self.as_i64().and_then(|i| u64::try_from(i).ok())
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            SqlValue::Text(s) => Some(s),
            _ => None,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, SqlValue::Null)
    }
}

impl From<i64> for SqlValue {
    fn from(value: i64) -> Self {
        SqlValue::Integer(value)
    }
}

impl From<u32> for SqlValue {
    fn from(value: u32) -> Self {
        SqlValue::Integer(i64::from(value))
    }
}

impl From<&str> for SqlValue {
    fn from(value: &str) -> Self {
        SqlValue::Text(value.to_string())
    }
}

impl From<String> for SqlValue {
    fn from(value: String) -> Self {
        SqlValue::Text(value)
    }
}

pub type Row = Vec<SqlValue>;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct SqlError(pub String);

/// One object's SQLite database, synchronously. Implemented by rusqlite and DO `SqlStorage`.
///
/// Only one statement per call, `?N` placeholders, and vanilla SQLite (upserts and `RETURNING` are
/// used; `BEGIN`, `PRAGMA` and `ATTACH` are not, since Durable Objects refuse them).
pub trait SqlConn {
    /// Run one statement and return every row it yields (writes yield rows only with `RETURNING`).
    fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<Row>, SqlError>;

    fn exec(&self, sql: &str, params: &[SqlValue]) -> Result<(), SqlError> {
        self.query(sql, params).map(|_| ())
    }

    /// Bytes of storage in use: the pages that hold data, not free ones, so deleting rows
    /// shrinks it as pages empty (Durable Objects' `sql.databaseSize`).
    fn database_size(&self) -> Result<u64, SqlError>;
}

impl<T: SqlConn + ?Sized> SqlConn for &T {
    fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<Row>, SqlError> {
        (**self).query(sql, params)
    }

    fn database_size(&self) -> Result<u64, SqlError> {
        (**self).database_size()
    }
}
