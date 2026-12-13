//! [`Sql`] over a Durable Object's SQLite storage (`ctx.storage.sql`).

use crucible_state::sql::{Row, Sql, SqlError, Value};
use worker::{SqlStorage, SqlStorageValue};

pub(crate) struct DoSql {
    sql: SqlStorage,
}

impl DoSql {
    pub(crate) fn new(sql: SqlStorage) -> Self {
        Self { sql }
    }
}

impl Sql for DoSql {
    fn query(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>, SqlError> {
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
