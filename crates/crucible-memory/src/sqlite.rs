use crucible_host::{Row, SqlConn, SqlError, SqlValue};
use rusqlite::types::{Value, ValueRef};

/// One object's database: an in-memory SQLite connection.
pub struct SqliteConn {
    conn: rusqlite::Connection,
}

fn err(error: rusqlite::Error) -> SqlError {
    SqlError(error.to_string())
}

impl SqliteConn {
    pub fn open_in_memory() -> Result<Self, SqlError> {
        Ok(Self { conn: rusqlite::Connection::open_in_memory().map_err(err)? })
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

impl SqlConn for SqliteConn {
    fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<Row>, SqlError> {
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
