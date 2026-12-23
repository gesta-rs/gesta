use gesta_host::{Row, SqlConn, SqlError, SqlValue};
use rusqlite::types::{Value, ValueRef};

/// One object's database: an in-memory SQLite connection.
pub struct SqliteConn {
    conn: rusqlite::Connection,
}

fn err(error: rusqlite::Error) -> SqlError {
    SqlError(error.to_string())
}

/// Open an in-memory SQLite connection, configuring SQLite first.
///
/// SQLite counts every allocation under one process-wide mutex (`SQLITE_CONFIG_MEMSTATUS`, on by
/// default). Nothing here reads the counts, and the lock serialises every thread that runs SQL:
/// explorer searches running in parallel spent most of their time waiting on it. It is turned off
/// once, before the first connection opens; SQLite refuses the setting after it has initialised.
pub(crate) fn open_in_memory() -> rusqlite::Result<rusqlite::Connection> {
    static CONFIGURE: std::sync::Once = std::sync::Once::new();
    CONFIGURE.call_once(|| {
        // SAFETY: `SQLITE_CONFIG_MEMSTATUS` takes one int. Every connection in this crate opens
        // after this call; if something else in the process already initialised SQLite, the call
        // returns SQLITE_MISUSE and changes nothing.
        unsafe {
            rusqlite::ffi::sqlite3_config(rusqlite::ffi::SQLITE_CONFIG_MEMSTATUS, 0);
        }
    });
    rusqlite::Connection::open_in_memory()
}

impl SqliteConn {
    pub fn open_in_memory() -> Result<Self, SqlError> {
        Ok(Self { conn: open_in_memory().map_err(err)? })
    }

    pub(crate) fn begin(&self) -> Result<(), SqlError> {
        self.conn.execute_batch("BEGIN IMMEDIATE").map_err(err)
    }

    pub(crate) fn commit(&self) -> Result<(), SqlError> {
        self.conn.execute_batch("COMMIT").map_err(err)
    }

    pub(crate) fn rollback(&self) -> Result<(), SqlError> {
        self.conn.execute_batch("ROLLBACK").map_err(err)
    }

    /// Rows written since the database opened (rolled-back writes included): unchanged means
    /// nothing was written.
    pub(crate) fn total_changes(&self) -> u64 {
        self.conn.total_changes()
    }
}

fn to_value(value: &SqlValue) -> Value {
    match value {
        SqlValue::Null => Value::Null,
        SqlValue::Integer(i) => Value::Integer(*i),
        SqlValue::Real(f) => Value::Real(*f),
        SqlValue::Text(s) => Value::Text(s.clone()),
        SqlValue::Blob(b) => Value::Blob(b.clone()),
    }
}

fn from_ref(value: ValueRef<'_>) -> SqlValue {
    match value {
        ValueRef::Null => SqlValue::Null,
        ValueRef::Integer(i) => SqlValue::Integer(i),
        ValueRef::Real(f) => SqlValue::Real(f),
        ValueRef::Text(t) => SqlValue::Text(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) => SqlValue::Blob(b.to_vec()),
    }
}

/// Refuses an integer a Durable Object would not bind exactly: its SQL takes JavaScript numbers,
/// exact up to 2^53 - 1. rusqlite binds any `i64`, so memory would hide the difference.
fn exact_in_javascript(params: &[SqlValue]) -> Result<(), SqlError> {
    const LARGEST: u64 = (1 << 53) - 1;
    for param in params {
        if let SqlValue::Integer(value) = param
            && value.unsigned_abs() > LARGEST
        {
            return Err(SqlError(format!("{value} is past 2^53 - 1, not exact in JavaScript")));
        }
    }
    Ok(())
}

impl SqlConn for SqliteConn {
    fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<Row>, SqlError> {
        exact_in_javascript(params)?;
        let mut statement = self.conn.prepare_cached(sql).map_err(err)?;
        let columns = statement.column_count();
        let values: Vec<Value> = params.iter().map(to_value).collect();
        let mut rows = statement.query(rusqlite::params_from_iter(values.iter())).map_err(err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(err)? {
            let mut values = Vec::with_capacity(columns);
            for index in 0..columns {
                values.push(from_ref(row.get_ref(index).map_err(err)?));
            }
            out.push(values);
        }
        Ok(out)
    }

    /// `(page_count - freelist_count) × page_size`, as Durable Objects compute it.
    fn database_size(&self) -> Result<u64, SqlError> {
        let pragma = |name: &str| -> Result<u64, SqlError> {
            let value: i64 =
                self.conn.pragma_query_value(None, name, |row| row.get(0)).map_err(err)?;
            Ok(u64::try_from(value).unwrap_or(0))
        };
        let pages = pragma("page_count")?.saturating_sub(pragma("freelist_count")?);
        Ok(pages * pragma("page_size")?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_integer_javascript_would_round_is_refused() {
        let largest = (1_i64 << 53) - 1;
        for exact in [0, largest, -largest] {
            assert_eq!(exact_in_javascript(&[SqlValue::Integer(exact)]), Ok(()), "{exact}");
        }
        for rounded in [largest + 1, -largest - 1, i64::MAX, i64::MIN] {
            let params = [SqlValue::Null, SqlValue::Integer(rounded)];
            assert!(exact_in_javascript(&params).is_err(), "{rounded}");
        }
    }
}
