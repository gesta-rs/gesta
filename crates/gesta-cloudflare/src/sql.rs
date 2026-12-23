use std::{cell::Cell, rc::Rc};

use gesta_host::{Row, SqlConn, SqlError, SqlValue};
use worker::{SqlStorage, SqlStorageValue};

use crate::rows::RowCount;

/// [`SqlConn`] over a Durable Object's SQLite storage (`ctx.storage.sql`).
pub struct DoSql {
    sql: SqlStorage,
    written: Rc<Cell<u64>>,
    /// The host's count for the row log, when the host built it.
    count: Option<Rc<RowCount>>,
}

impl DoSql {
    pub fn new(sql: SqlStorage) -> Self {
        Self { sql, written: Rc::default(), count: None }
    }

    /// Like [`DoSql::new`], adding each statement's rows to `count` as well.
    pub(crate) fn counted(sql: SqlStorage, count: Rc<RowCount>) -> Self {
        Self { sql, written: Rc::default(), count: Some(count) }
    }

    /// The rows its statements have written so far (each cursor's `rowsWritten`). Shared, so
    /// it can be read once the connection has moved into a transaction.
    pub fn written(&self) -> Rc<Cell<u64>> {
        self.written.clone()
    }
}

impl SqlConn for DoSql {
    fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<Row>, SqlError> {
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
        if let Some(count) = &self.count {
            count.add_rows(written);
        }
        Ok(rows)
    }

    fn database_size(&self) -> Result<u64, SqlError> {
        Ok(self.sql.database_size() as u64)
    }
}

fn to_storage(value: &SqlValue) -> SqlStorageValue {
    match value {
        SqlValue::Null => SqlStorageValue::Null,
        // Every integer Gesta stores is far below 2^53, so the JS number is exact.
        SqlValue::Integer(i) => SqlStorageValue::Integer(*i),
        SqlValue::Real(f) => SqlStorageValue::Float(*f),
        SqlValue::Text(text) => SqlStorageValue::String(text.clone()),
        SqlValue::Blob(bytes) => SqlStorageValue::Blob(bytes.clone()),
    }
}

fn from_storage(value: SqlStorageValue) -> SqlValue {
    match value {
        SqlStorageValue::Null => SqlValue::Null,
        SqlStorageValue::Boolean(b) => SqlValue::Integer(i64::from(b)),
        SqlStorageValue::Integer(i) => SqlValue::Integer(i),
        SqlStorageValue::Float(f) => SqlValue::Real(f),
        SqlStorageValue::String(text) => SqlValue::Text(text),
        SqlStorageValue::Blob(bytes) => SqlValue::Blob(bytes),
    }
}
