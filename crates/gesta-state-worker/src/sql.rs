//! [`Sql`] over a Durable Object's SQLite storage (`ctx.storage.sql`).

use std::{cell::Cell, rc::Rc};

use gesta_state::sql::{Row, Sql, SqlError, Value};
use worker::{SqlStorage, SqlStorageValue};

pub(crate) struct DoSql {
    sql: SqlStorage,
    written: Rc<Cell<u64>>,
}

impl DoSql {
    pub(crate) fn new(sql: SqlStorage) -> Self {
        Self { sql, written: Rc::default() }
    }

    /// The rows its statements have written so far (each cursor's `rowsWritten`). Shared, so
    /// it can be read once the connection has moved into a transaction.
    pub(crate) fn written(&self) -> Rc<Cell<u64>> {
        self.written.clone()
    }
}

impl Sql for DoSql {
    fn query(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>, SqlError> {
        let bindings: Vec<SqlStorageValue> = params.iter().map(to_storage).collect();
        let cursor = self.sql.exec(sql, bindings).map_err(|e| SqlError(e.to_string()))?;
        let rows = cursor
            .raw()
            .map(|row| {
                row.map(|values| values.into_iter().map(from_storage).collect())
                    .map_err(|e| SqlError(e.to_string()))
            })
            .collect::<Result<Vec<Row>, SqlError>>()?;
        // Final once the cursor is read to its end.
        let written = u64::try_from(cursor.rows_written()).unwrap_or(u64::MAX);
        self.written.set(self.written.get().saturating_add(written));
        Ok(rows)
    }
}

fn to_storage(value: &Value) -> SqlStorageValue {
    match value {
        Value::Null => SqlStorageValue::Null,
        // Every integer the store keeps is below 2^53, so the JavaScript number is exact.
        Value::Integer(i) => SqlStorageValue::Integer(*i),
        Value::Real(f) => SqlStorageValue::Float(*f),
        Value::Text(text) => SqlStorageValue::String(text.clone()),
        Value::Blob(bytes) => SqlStorageValue::Blob(bytes.clone()),
    }
}

fn from_storage(value: SqlStorageValue) -> Value {
    match value {
        SqlStorageValue::Null => Value::Null,
        SqlStorageValue::Boolean(b) => Value::Integer(i64::from(b)),
        SqlStorageValue::Integer(i) => Value::Integer(i),
        SqlStorageValue::Float(f) => Value::Real(f),
        SqlStorageValue::String(text) => Value::Text(text),
        SqlStorageValue::Blob(bytes) => Value::Blob(bytes),
    }
}
