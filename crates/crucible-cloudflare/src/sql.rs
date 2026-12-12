use crucible_host::{Row, SqlConn, SqlError, SqlValue};
use worker::{SqlStorage, SqlStorageValue};

/// [`SqlConn`] over a Durable Object's SQLite storage (`ctx.storage.sql`).
pub struct DoSql {
    sql: SqlStorage,
}

impl DoSql {
    pub fn new(sql: SqlStorage) -> Self {
        Self { sql }
    }
}

impl SqlConn for DoSql {
    fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<Row>, SqlError> {
        let bindings: Vec<SqlStorageValue> = params.iter().map(to_storage).collect();
        let cursor = self.sql.exec(sql, bindings).map_err(|e| SqlError(e.to_string()))?;
        cursor
            .raw()
            .map(|row| {
                row.map(|values| values.into_iter().map(from_storage).collect())
                    .map_err(|e| SqlError(e.to_string()))
            })
            .collect()
    }

    fn database_size(&self) -> Result<u64, SqlError> {
        Ok(self.sql.database_size() as u64)
    }
}

fn to_storage(value: &SqlValue) -> SqlStorageValue {
    match value {
        SqlValue::Null => SqlStorageValue::Null,
        // Every integer Crucible stores is far below 2^53, so the JS number is exact.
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
