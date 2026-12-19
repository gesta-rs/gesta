//! Projections: read models kept in a SQL database (Cloudflare D1, or Postgres through
//! Hyperdrive) that a Worker queries directly, for the questions views answer badly (lists,
//! filters, joins across streams).
//!
//! A projection is pure, like a view: [`ProjectionOf::project`] turns an event into SQL
//! statements, and the framework applies them. Statements are computed when the aggregate
//! commits and staged in its outbox; its alarm applies them to the database in order, each event's
//! statements together with a checkpoint for `(projection, stream)` in one transaction. So each
//! event's statements take effect exactly once, in stream order, even when a delivery's answer is
//! lost and it is sent again: statements need not be idempotent (`balance = balance + ?` is fine).
//! Statements are in the database's own dialect ([`Dialect`]): `?N` placeholders on D1, `$N` on
//! Postgres.
//!
//! A D1 database's tables come from migrations ([`Migration`]) the deployment applies before the
//! Worker runs. A projection may also list [`Projection::SETUP`] statements, run when a batch
//! finds a table missing. A projection added after history exists is filled by backfill.
//!
//! A projection into any other store is a [`Handler`]: the Worker writes each event to the store
//! itself, at least once and in order per stream.
//!
//! ```
//! use gesta_core::{Binding, Envelope, Projection, ProjectionOf, Sql, bindings::D1};
//! # use gesta_core::{Aggregate, Event};
//! # use serde::{Deserialize, Serialize};
//! # struct Account;
//! # #[derive(Debug, Clone, Serialize, Deserialize)]
//! # enum AccountEvent { Opened { owner: String } }
//! # impl Event for AccountEvent { fn kind(&self) -> &'static str { "Opened" } }
//! # impl Aggregate for Account {
//! #     const NAME: &'static str = "Account";
//! #     type State = (); type Event = AccountEvent;
//! #     fn initial() {} fn evolve(_: &mut (), _: &AccountEvent) {}
//! # }
//!
//! pub const LEDGER: Binding<D1> = Binding::new("LEDGER");
//!
//! pub struct Accounts;
//!
//! impl Projection for Accounts {
//!     const NAME: &'static str = "Accounts";
//!     type Database = D1;
//!     const DATABASE: Binding<D1> = LEDGER;
//! }
//!
//! impl ProjectionOf<Account> for Accounts {
//!     fn project(e: &Envelope<AccountEvent>, sql: &mut Sql) {
//!         let AccountEvent::Opened { owner } = &e.event;
//!         sql.exec("INSERT INTO accounts (id, owner) VALUES (?1, ?2)", [e.stream.id.as_str().into(), owner.into()]);
//!     }
//! }
//! ```

use serde::{Deserialize, Serialize};

use crate::{
    Aggregate, Envelope,
    bindings::{Binding, Dialect, SqlDatabase},
};

/// A read model in a SQL database. Implement it on a marker type, then [`ProjectionOf`] for each
/// aggregate it reads, and register it with `ModelBuilder::projection`.
pub trait Projection: 'static {
    /// Stable name: part of every checkpoint the projection writes.
    const NAME: &'static str;
    /// The kind of database: [`crate::bindings::D1`] or [`crate::bindings::Postgres`].
    type Database: SqlDatabase;
    /// The database the projection writes to. The Worker must bind it.
    const DATABASE: Binding<Self::Database>;
    /// Statements that create what the projection writes to, in its database's dialect. They
    /// must be idempotent (`CREATE TABLE IF NOT EXISTS`): they run, with gesta's own tables, in
    /// one transaction whenever a batch finds a table missing. Empty by default, for a database
    /// whose schema comes from migrations.
    const SETUP: &'static [&'static str] = &[];
}

/// A projection into a store gesta does not write SQL to: a search index, a warehouse, an HTTP
/// API. Implement it on a marker type and register it with `ModelBuilder::handler`; the Worker
/// supplies the code that writes to the store (`gesta_host::HandlerOf`). Each stream's events
/// reach it in order, at least once, each with a key that is the same on every delivery.
pub trait Handler: 'static {
    /// Stable name: part of every entry's key, and of the projection's route.
    const NAME: &'static str;
}

/// How projection `Self` turns events of aggregate `A` into SQL.
pub trait ProjectionOf<A: Aggregate>: Projection {
    /// Add the statements that apply `event` (none, if it does not matter here). Must be pure:
    /// it runs when the aggregate commits, not when the statements are applied.
    fn project(event: &Envelope<A::Event>, sql: &mut Sql);
}

/// A value bound to a `?N` parameter. D1 binds numbers as JavaScript numbers, so integers must be
/// within ±(2^53 − 1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SqlArg {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
}

impl SqlArg {
    /// The value in Postgres's text format, `None` for `NULL`. Gesta sends Postgres every
    /// parameter as text with no declared type, so the server reads it as whatever its place in
    /// the statement needs: `5` into a `bigint` or a `numeric`, `1` into a `boolean`, a string
    /// into `text`, `jsonb` or `timestamptz`.
    pub fn to_text(&self) -> Option<String> {
        match self {
            Self::Null => None,
            Self::Integer(n) => Some(n.to_string()),
            Self::Real(x) => Some(x.to_string()),
            Self::Text(text) => Some(text.clone()),
        }
    }
}

/// Integers JavaScript numbers hold exactly.
pub const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

/// D1's limits on one statement: its SQL text, its bound parameters, and any one string
/// (a value, so a row, over 2 MB cannot be stored). Checked at commit, so a projection that would
/// exceed them fails its command instead of jamming its lane.
pub const D1_MAX_SQL_BYTES: usize = 100_000;
pub const D1_MAX_PARAMS: usize = 100;
pub const D1_MAX_VALUE_BYTES: usize = 2_000_000;

/// The most parameters one Postgres statement binds. Postgres has no limit of its own on SQL
/// text or values that a projection reaches first: the outbox's message cap bounds them.
pub const PG_MAX_PARAMS: usize = 65_535;

impl From<&str> for SqlArg {
    fn from(value: &str) -> Self {
        Self::Text(value.to_string())
    }
}

impl From<String> for SqlArg {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}

impl From<&String> for SqlArg {
    fn from(value: &String) -> Self {
        Self::Text(value.clone())
    }
}

impl From<i64> for SqlArg {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl From<u64> for SqlArg {
    /// Values over `i64::MAX` saturate; [`Sql::exec`] then reports them as out of range.
    fn from(value: u64) -> Self {
        Self::Integer(i64::try_from(value).unwrap_or(i64::MAX))
    }
}

impl From<u32> for SqlArg {
    fn from(value: u32) -> Self {
        Self::Integer(value.into())
    }
}

impl From<i32> for SqlArg {
    fn from(value: i32) -> Self {
        Self::Integer(value.into())
    }
}

impl From<bool> for SqlArg {
    fn from(value: bool) -> Self {
        Self::Integer(value.into())
    }
}

impl From<f64> for SqlArg {
    fn from(value: f64) -> Self {
        Self::Real(value)
    }
}

impl<T: Into<SqlArg>> From<Option<T>> for SqlArg {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Null, Into::into)
    }
}

/// One SQL statement and its parameters.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Statement {
    pub sql: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub params: Vec<SqlArg>,
}

impl Statement {
    pub fn new(sql: impl Into<String>, params: impl IntoIterator<Item = SqlArg>) -> Self {
        Self { sql: sql.into(), params: params.into_iter().collect() }
    }
}

/// The statements a projection adds for one event, in its database's [`Dialect`]. Each is
/// checked against the dialect's limits as it is added.
#[derive(Debug)]
pub struct Sql {
    pub(crate) dialect: Dialect,
    pub(crate) statements: Vec<Statement>,
    pub(crate) error: Option<String>,
}

impl Default for Sql {
    /// Statements for D1.
    fn default() -> Self {
        Self::new(Dialect::Sqlite)
    }
}

impl Sql {
    pub fn new(dialect: Dialect) -> Self {
        Self { dialect, statements: Vec::new(), error: None }
    }

    /// The dialect the statements are in: `?N` placeholders for SQLite (D1), `$N` for Postgres.
    pub fn dialect(&self) -> Dialect {
        self.dialect
    }

    /// Add a statement, with values for its `?1`, `?2`, … parameters (`$1`, `$2`, … on Postgres).
    pub fn exec(&mut self, sql: impl Into<String>, params: impl IntoIterator<Item = SqlArg>) {
        let statement = Statement::new(sql, params);
        let problem = match self.dialect {
            Dialect::Sqlite => sqlite_problem(&statement),
            Dialect::Postgres => postgres_problem(&statement),
        };
        if let (Some(problem), None) = (problem, &self.error) {
            let sql: String = statement.sql.chars().take(80).collect();
            self.error = Some(format!("statement `{sql}`: {problem}"));
        }
        self.statements.push(statement);
    }

    pub fn statements(&self) -> &[Statement] {
        &self.statements
    }
}

/// What D1 would refuse in `statement`.
fn sqlite_problem(statement: &Statement) -> Option<String> {
    let out_of_range = statement.params.iter().any(|param| {
        matches!(param, SqlArg::Integer(n) if !(-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(n))
            || matches!(param, SqlArg::Real(x) if !x.is_finite())
    });
    if out_of_range {
        Some("a parameter is out of range (integers within ±(2^53 - 1), finite reals)".into())
    } else if statement.sql.len() > D1_MAX_SQL_BYTES {
        Some(format!("its SQL is {} bytes (D1 allows {D1_MAX_SQL_BYTES})", statement.sql.len()))
    } else if statement.params.len() > D1_MAX_PARAMS {
        Some(format!("it has {} parameters (D1 allows {D1_MAX_PARAMS})", statement.params.len()))
    } else {
        statement.params.iter().find_map(|param| {
            let bytes = match param {
                SqlArg::Text(text) => text.len(),
                _ => 0,
            };
            (bytes > D1_MAX_VALUE_BYTES)
                .then(|| format!("a parameter is {bytes} bytes (D1 allows {D1_MAX_VALUE_BYTES})"))
        })
    }
}

/// What Postgres would refuse in `statement`: more than [`PG_MAX_PARAMS`] parameters, a real
/// that is not finite (JSON cannot carry it), or text holding NUL, which Postgres cannot store.
fn postgres_problem(statement: &Statement) -> Option<String> {
    if statement.params.len() > PG_MAX_PARAMS {
        return Some(format!(
            "it has {} parameters (Postgres allows {PG_MAX_PARAMS})",
            statement.params.len()
        ));
    }
    statement.params.iter().find_map(|param| match param {
        SqlArg::Real(x) if !x.is_finite() => {
            Some("a parameter is out of range (finite reals)".to_string())
        }
        SqlArg::Text(text) if text.contains('\0') => {
            Some("a text parameter holds NUL, which Postgres cannot store".to_string())
        }
        _ => None,
    })
}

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
    fn parameters_must_fit_a_javascript_number() {
        let mut sql = Sql::default();
        sql.exec("SELECT ?1, ?2, ?3", [1u64.into(), "x".into(), None::<u64>.into()]);
        assert_eq!(sql.error, None);
        assert_eq!(
            serde_json::to_string(&sql.statements).unwrap(),
            r#"[{"sql":"SELECT ?1, ?2, ?3","params":[1,"x",null]}]"#
        );
        sql.exec("SELECT ?1", [(1u64 << 53).into()]);
        assert!(
            sql.error.as_deref().is_some_and(|e| e.contains("out of range")),
            "{:?}",
            sql.error
        );
    }

    #[test]
    fn statements_must_fit_d1() {
        let error = |sql: &str, params: Vec<SqlArg>| {
            let mut out = Sql::default();
            out.exec(sql, params);
            out.error.unwrap_or_default()
        };
        assert_eq!(error("SELECT ?1", vec!["x".repeat(D1_MAX_VALUE_BYTES).into()]), "");
        let big = error("SELECT ?1", vec!["x".repeat(D1_MAX_VALUE_BYTES + 1).into()]);
        assert!(big.contains("2000001 bytes"), "{big}");
        let long = error(&format!("SELECT '{}'", "x".repeat(D1_MAX_SQL_BYTES)), Vec::new());
        assert!(long.contains("D1 allows 100000"), "{long}");
        let many = error("SELECT 1", (0..=D1_MAX_PARAMS as i64).map(SqlArg::from).collect());
        assert!(many.contains("101 parameters"), "{many}");
        assert_eq!(Sql::default().dialect(), Dialect::Sqlite);
    }

    #[test]
    fn postgres_takes_any_integer_and_its_own_parameter_cap_but_no_nul() {
        let error = |sql: &str, params: Vec<SqlArg>| {
            let mut out = Sql::new(Dialect::Postgres);
            out.exec(sql, params);
            out.error.unwrap_or_default()
        };
        assert_eq!(error("SELECT $1, $2", vec![i64::MAX.into(), i64::MIN.into()]), "");
        let most = (0..PG_MAX_PARAMS as i64).map(SqlArg::from).collect();
        assert_eq!(error("SELECT 1", most), "");
        let many = error("SELECT 1", (0..=PG_MAX_PARAMS as i64).map(SqlArg::from).collect());
        assert!(many.contains("65536 parameters (Postgres allows 65535)"), "{many}");
        let nul = error("SELECT $1", vec!["a\0b".into()]);
        assert!(nul.contains("NUL"), "{nul}");
        let nan = error("SELECT $1", vec![f64::NAN.into()]);
        assert!(nan.contains("out of range"), "{nan}");
        // The outbox's message cap bounds Postgres statements and values, not D1's limits.
        let long = format!("SELECT '{}', $1", "x".repeat(D1_MAX_SQL_BYTES));
        assert_eq!(error(&long, vec!["x".repeat(D1_MAX_VALUE_BYTES + 1).into()]), "");
    }
}
