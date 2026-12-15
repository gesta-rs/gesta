//! The sync SQL the store runs on: Durable Object SQLite in the Worker, rusqlite in tests.

/// A SQLite value. Durable Object SQLite returns numbers as JavaScript doubles, so integer readers
/// also accept integral `Real`s (every integer the store keeps is far below 2^53).
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

/// Largest integer a JavaScript double represents exactly.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

impl Value {
    /// Saturates at `i64::MAX` (unreachable for tokens, sequence numbers and times).
    pub fn int(value: u64) -> Self {
        Self::Integer(i64::try_from(value).unwrap_or(i64::MAX))
    }

    pub fn text(value: impl Into<String>) -> Self {
        Self::Text(value.into())
    }

    pub fn as_u64(&self) -> Option<u64> {
        match *self {
            Self::Integer(i) => u64::try_from(i).ok(),
            Self::Real(f) if f.fract() == 0.0 && (0.0..=MAX_SAFE_INTEGER).contains(&f) => {
                Some(f as u64)
            }
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s),
            _ => None,
        }
    }

    pub fn into_text(self) -> Option<String> {
        match self {
            Self::Text(s) => Some(s),
            _ => None,
        }
    }

    pub fn into_blob(self) -> Option<Vec<u8>> {
        match self {
            Self::Blob(b) => Some(b),
            _ => None,
        }
    }
}

pub type Row = Vec<Value>;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct SqlError(pub String);

/// One object's SQLite database.
///
/// One statement per call, `?N` placeholders, and plain SQLite: no `BEGIN`, `PRAGMA` or
/// `ATTACH`, which Durable Objects refuse. Transactions come from the platform, around each
/// request.
pub trait Sql {
    /// Run one statement and return every row it yields.
    fn query(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>, SqlError>;

    fn exec(&self, sql: &str, params: &[Value]) -> Result<(), SqlError> {
        self.query(sql, params).map(|_| ())
    }
}

impl<T: Sql + ?Sized> Sql for &T {
    fn query(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>, SqlError> {
        (**self).query(sql, params)
    }
}
