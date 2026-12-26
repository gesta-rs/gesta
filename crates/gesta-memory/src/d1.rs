//! A stand-in for a D1 database: an in-memory SQLite connection that runs batches in a
//! transaction, as D1 does.

use std::cell::Cell;

use gesta_core::{Json, Statement};
use gesta_host::projections::{Database, DbError};
use gesta_sqlite_migrations::{MIGRATIONS_TABLE, Migration};

pub(crate) struct FakeD1 {
    conn: rusqlite::Connection,
    /// Taken down ([`crate::Memory::take_down`]): every batch fails as unreachable.
    pub(crate) down: Cell<bool>,
    /// Batches asked of it, answered or not.
    pub(crate) calls: Cell<u64>,
}

impl FakeD1 {
    pub(crate) fn new() -> Result<Self, String> {
        Ok(Self {
            conn: crate::sqlite::open_in_memory().map_err(|e| e.to_string())?,
            down: Cell::new(false),
            calls: Cell::new(0),
        })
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

    /// Every table but `d1_migrations`, by name, with its rows sorted: the same data reads the
    /// same whatever order it was written in.
    pub(crate) fn dump(&self) -> Result<Json, String> {
        let tables = gesta_sqlite::run(
            &self.conn,
            &[Statement::new(
                "SELECT name FROM sqlite_master WHERE type = 'table'
               AND name NOT LIKE 'sqlite_%' AND name <> 'd1_migrations' ORDER BY name",
                [],
            )],
        )?;
        let mut dump = serde_json::Map::new();
        for table in tables.into_iter().flatten() {
            let Some(name) = table.get("name").and_then(Json::as_str) else { continue };
            let rows = gesta_sqlite::run(
                &self.conn,
                &[Statement::new(format!("SELECT * FROM \"{name}\""), [])],
            )?;
            let mut rows: Vec<Json> = rows.into_iter().flatten().collect();
            rows.sort_by_cached_key(Json::to_string);
            dump.insert(name.to_string(), Json::Array(rows));
        }
        Ok(Json::Object(dump))
    }

    /// Run statements in one transaction (D1's `batch`).
    pub(crate) fn transaction(&self, statements: &[Statement]) -> Result<Vec<Vec<Json>>, String> {
        self.conn.execute_batch("BEGIN").map_err(|e| e.to_string())?;
        match gesta_sqlite::run(&self.conn, statements) {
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
    async fn batch(&self, statements: Vec<Statement>) -> Result<Vec<Vec<Json>>, DbError> {
        self.calls.set(self.calls.get().saturating_add(1));
        if self.down.get() {
            return Err(DbError::unreachable("injected outage: the database is down"));
        }
        self.transaction(&statements).map_err(DbError::sqlite)
    }
}
