//! SQLite migration files and the SQL to apply them with Wrangler's `d1_migrations` table.

/// A schema migration for a projection database: a file of SQL, applied once, in name order.
/// Deployments record applied migrations by name in the `d1_migrations` table, as
/// `wrangler d1 migrations apply` does, so either can apply them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Migration {
    pub name: &'static str,
    pub sql: &'static str,
}

/// Where applied migrations are recorded: the table `wrangler d1 migrations apply` uses.
pub const MIGRATIONS_TABLE: &str = "CREATE TABLE IF NOT EXISTS d1_migrations(
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT UNIQUE,
    applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
);";

impl Migration {
    /// Check the name (see [`migration_sql`]).
    pub fn check(&self) -> Result<(), String> {
        check_migration_name(self.name)
    }

    /// The SQL that applies this migration and records it (see [`migration_sql`]).
    pub fn apply_sql(&self) -> Result<String, String> {
        migration_sql(self.name, self.sql)
    }
}

/// A migration's name must be a file name of ASCII letters, digits, `_`, `-` and `.`, ending
/// `.sql` (it is quoted into the SQL that records it).
pub fn check_migration_name(name: &str) -> Result<(), String> {
    let allowed = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.');
    if !name.ends_with(".sql") || !name.chars().all(allowed) || name.starts_with('.') {
        return Err(format!(
            "migration name {name:?} must be a file name of letters, digits, '_', '-' and '.', ending .sql"
        ));
    }
    Ok(())
}

/// The SQL that applies a migration and records it in `d1_migrations`, sent as one query, as
/// `wrangler d1 migrations apply` does.
pub fn migration_sql(name: &str, sql: &str) -> Result<String, String> {
    check_migration_name(name)?;
    Ok(format!("{sql}\nINSERT INTO d1_migrations (name) values ('{name}');"))
}

/// List migration files, embedded at compile time, from a directory next to the calling file:
/// `migrations!("../migrations", "0001_accounts.sql", "0002_alerts.sql")`.
#[macro_export]
macro_rules! migrations {
    ($dir:literal, $($file:literal),+ $(,)?) => {
        &[$($crate::Migration { name: $file, sql: include_str!(concat!($dir, "/", $file)) }),+]
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recording_follows_the_file_in_the_same_query_even_after_a_line_comment() {
        let file = Migration { name: "0001_add.sql", sql: "CREATE TABLE t(n); -- first" };
        assert_eq!(
            file.apply_sql().unwrap(),
            "CREATE TABLE t(n); -- first\nINSERT INTO d1_migrations (name) values ('0001_add.sql');"
        );
    }

    #[test]
    fn invalid_names_never_enter_the_recording_statement() {
        for name in [".sql", "../add.sql", "add.sql.bak", "bad'quote.sql", "add\n.sql"] {
            assert!(migration_sql(name, "SELECT 1;").is_err(), "{name:?}");
        }
    }
}
