use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use gesta_core::{Json, Statement};
use gesta_host::{
    HostError,
    projections::{Database, DbError},
};
use gesta_sqlite_migrations::{MIGRATIONS_TABLE, Migration};
use rusqlite::{
    Connection,
    hooks::{AuthAction, AuthContext, Authorization},
};

use crate::{Stage, barrier, failure};

const SQL_HISTORY: &str = "CREATE TABLE native_migrations (
    name TEXT PRIMARY KEY NOT NULL, sql TEXT NOT NULL
)";

pub(super) fn validate(migrations: &[Migration]) -> Result<(), HostError> {
    let mut names = BTreeSet::new();
    for migration in migrations {
        migration.check().map_err(failure)?;
        if !names.insert(migration.name) {
            return Err(failure(format!("duplicate migration {}", migration.name)));
        }
    }
    Ok(())
}

/// SQLite with D1 batch semantics. Only the host can end a transaction. In particular,
/// a migration containing COMMIT must not commit its SQL without its migration record.
pub struct Sqlite {
    conn: Connection,
    in_statement: Arc<AtomicBool>,
}

impl Sqlite {
    pub(super) fn open(
        stage: &Stage,
        name: &str,
        migrations: &[Migration],
    ) -> Result<Self, HostError> {
        let schema = format!("{MIGRATIONS_TABLE}\n{SQL_HISTORY};");
        let db = Self::new(stage.store(&format!("sqlite:{name}"), &schema)?)?;
        db.migrate(migrations)?;
        Ok(db)
    }

    pub(super) fn new(mut conn: Connection) -> Result<Self, HostError> {
        let in_statement = Arc::new(AtomicBool::new(false));
        let active = in_statement.clone();
        conn.authorizer(Some(move |ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Attach { .. } | AuthAction::Detach { .. } | AuthAction::Pragma { .. } => {
                Authorization::Deny
            }
            AuthAction::Transaction { .. } | AuthAction::Savepoint { .. }
                if active.load(Ordering::Relaxed) =>
            {
                Authorization::Deny
            }
            _ => Authorization::Allow,
        }))
        .map_err(failure)?;
        Ok(Self { conn, in_statement })
    }

    fn migrate(&self, migrations: &[Migration]) -> Result<(), HostError> {
        let mut applied = self
            .conn
            .prepare(
                "SELECT d.name, m.sql FROM d1_migrations d
            LEFT JOIN native_migrations m USING(name) ORDER BY d.id",
            )
            .map_err(failure)?;
        let mut remaining = migrations.iter();
        {
            let mut rows = applied.query([]).map_err(failure)?;
            while let Some(row) = rows.next().map_err(failure)? {
                let name: String = row.get(0).map_err(failure)?;
                let sql: String = row.get(1).map_err(failure)?;
                if !remaining.next().is_some_and(|m| m.name == name && m.sql == sql) {
                    return Err(failure(format!(
                        "applied migration {name} changed, moved or missing"
                    )));
                }
            }
        }
        for migration in remaining {
            let tx = self.conn.unchecked_transaction().map_err(failure)?;
            let sql = migration.apply_sql().map_err(failure)?;
            self.in_statement.store(true, Ordering::Relaxed);
            let result = tx.execute_batch(&sql);
            self.in_statement.store(false, Ordering::Relaxed);
            result.map_err(|e| failure(format!("migration {}: {e}", migration.name)))?;
            tx.execute(
                "INSERT INTO native_migrations(name,sql) VALUES (?,?)",
                [migration.name, migration.sql],
            )
            .map_err(failure)?;
            tx.commit().map_err(failure)?;
            barrier("migrate");
        }
        Ok(())
    }

    pub(super) fn transaction(&self, statements: &[Statement]) -> Result<Vec<Vec<Json>>, String> {
        let tx = self.conn.unchecked_transaction().map_err(|e| e.to_string())?;
        self.in_statement.store(true, Ordering::Relaxed);
        let result = gesta_sqlite::run(&tx, statements);
        self.in_statement.store(false, Ordering::Relaxed);
        let rows = result?;
        tx.commit().map_err(|e| e.to_string())?;
        Ok(rows)
    }

    pub fn query(&self, statement: &Statement) -> Result<Vec<Json>, HostError> {
        Ok(self
            .transaction(std::slice::from_ref(statement))
            .map_err(failure)?
            .pop()
            .unwrap_or_default())
    }
}

impl Database for Sqlite {
    async fn batch(&self, statements: Vec<Statement>) -> Result<Vec<Vec<Json>>, DbError> {
        self.transaction(&statements).map_err(DbError::sqlite)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn applied_prefix_is_immutable_and_failed_migration_resumes_without_partial_sql() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(MIGRATIONS_TABLE).unwrap();
        conn.execute_batch(SQL_HISTORY).unwrap();
        let db = Sqlite::new(conn).unwrap();
        let first =
            Migration { name: "one.sql", sql: "CREATE TABLE log(n); INSERT INTO log VALUES (1);" };
        let second = Migration { name: "two.sql", sql: "INSERT INTO log VALUES (2);" };
        let escaped = Migration { sql: "INSERT INTO log VALUES (3); COMMIT;", ..second };
        assert!(db.migrate(&[first, escaped]).is_err());
        db.migrate(&[first, second]).unwrap();
        db.migrate(&[first, second]).unwrap();
        assert!(db.migrate(&[second, first]).is_err());
        assert!(db.migrate(&[first, escaped]).is_err());
        assert!(db.migrate(&[first]).is_err());
        assert_eq!(
            db.query(&Statement::new("SELECT n FROM log ORDER BY n", [])).unwrap(),
            [json!({"n":1}), json!({"n":2})]
        );
    }
}
