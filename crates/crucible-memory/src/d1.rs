//! A stand-in for a D1 database: an in-memory SQLite connection that runs batches in a
//! transaction, as D1 does.

use crucible_core::{Json, MIGRATIONS_TABLE, Migration, SqlArg, Statement};
use crucible_host::projections::Database;
use rusqlite::types::{Value, ValueRef};

pub(crate) struct FakeD1 {
    conn: rusqlite::Connection,
}

fn value(arg: &SqlArg) -> Value {
    match arg {
        SqlArg::Null => Value::Null,
        SqlArg::Integer(n) => Value::Integer(*n),
        SqlArg::Real(x) => Value::Real(*x),
        SqlArg::Text(text) => Value::Text(text.clone()),
    }
}

fn json(value: ValueRef<'_>) -> Json {
    match value {
        ValueRef::Null => Json::Null,
        ValueRef::Integer(n) => Json::from(n),
        ValueRef::Real(x) => Json::from(x),
        ValueRef::Text(text) => Json::String(String::from_utf8_lossy(text).into_owned()),
        ValueRef::Blob(bytes) => Json::Array(bytes.iter().map(|b| Json::from(*b)).collect()),
    }
}

impl FakeD1 {
    pub(crate) fn new() -> Result<Self, String> {
        Ok(Self { conn: rusqlite::Connection::open_in_memory().map_err(|e| e.to_string())? })
    }

    /// Apply the migrations not yet recorded in `d1_migrations`, in order, as wrangler does.
    pub(crate) fn migrate(&self, migrations: &[Migration]) -> Result<Vec<&'static str>, String> {
        self.conn.execute_batch(MIGRATIONS_TABLE).map_err(|e| e.to_string())?;
        let mut applied = Vec::new();
        for migration in migrations {
            let done: bool = self
                .conn
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM d1_migrations WHERE name = ?1)",
                    [migration.name],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())?;
            if done {
                continue;
            }
            let sql = migration.apply_sql()?;
            self.conn.execute_batch(&format!("BEGIN;\n{sql}\nCOMMIT;")).map_err(|e| {
                let _ = self.conn.execute_batch("ROLLBACK");
                format!("migration {}: {e}", migration.name)
            })?;
            applied.push(migration.name);
        }
        Ok(applied)
    }

    /// Run statements without a transaction of their own, returning each one's rows.
    fn run(&self, statements: &[Statement]) -> Result<Vec<Vec<Json>>, String> {
        let mut results = Vec::with_capacity(statements.len());
        for statement in statements {
            let mut prepared = self.conn.prepare(&statement.sql).map_err(|e| e.to_string())?;
            let columns: Vec<String> = prepared.column_names().map(str::to_string).collect();
            let params = rusqlite::params_from_iter(statement.params.iter().map(value));
            let mut rows = prepared.query(params).map_err(|e| e.to_string())?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                let mut object = serde_json::Map::new();
                for (index, column) in columns.iter().enumerate() {
                    let cell = row.get_ref(index).map_err(|e| e.to_string())?;
                    object.insert(column.clone(), json(cell));
                }
                out.push(Json::Object(object));
            }
            results.push(out);
        }
        Ok(results)
    }

    /// Run statements in one transaction (D1's `batch`).
    pub(crate) fn transaction(&self, statements: &[Statement]) -> Result<Vec<Vec<Json>>, String> {
        self.conn.execute_batch("BEGIN").map_err(|e| e.to_string())?;
        match self.run(statements) {
            Ok(results) => {
                self.conn.execute_batch("COMMIT").map_err(|e| e.to_string())?;
                Ok(results)
            }
            Err(error) => {
                let _ = self.conn.execute_batch("ROLLBACK");
                Err(error)
            }
        }
    }
}

impl Database for FakeD1 {
    async fn batch(&self, statements: Vec<Statement>) -> Result<Vec<Vec<Json>>, String> {
        self.transaction(&statements)
    }
}
