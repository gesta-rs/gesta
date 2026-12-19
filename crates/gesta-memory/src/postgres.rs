//! Postgres for memory's SQL projections (`pg:` lanes), behind the `postgres` feature.
//!
//! The server is one Postgres 17 container per test process, started on first use with
//! testcontainers (Docker) and stopped once nothing holds it; or, when `GESTA_TEST_POSTGRES`
//! names one (`postgres://user:password@host:port/database`, a database the user may create
//! databases from), that server. Each [`crate::Memory`] gets a database of its own
//! ([`TestDatabase`]); a database given back is emptied and handed out again, so an explorer
//! search does not make one per schedule.
//!
//! Statements run as production runs them over Hyperdrive: in one transaction, through
//! `query_typed`, every parameter text with no declared type ([`gesta_core::SqlArg::to_text`]).

use std::{
    cell::{Cell, RefCell},
    error::Error as StdError,
    sync::{Arc, Mutex, MutexGuard, Weak, atomic::AtomicU64, atomic::Ordering},
};

use gesta_core::{Json, Statement};
use gesta_host::projections::{Database, DbError};
use postgres::{
    Client, Config, NoTls, Row,
    types::{Format, IsNull, Kind, ToSql, Type, to_sql_checked},
};
use testcontainers_modules::{
    postgres::Postgres as Image,
    testcontainers::{Container, ImageExt, runners::SyncRunner},
};

/// Names the Postgres server to use instead of a container.
pub const SERVER_VAR: &str = "GESTA_TEST_POSTGRES";

/// The server tests use: a container, or [`SERVER_VAR`]'s.
struct Server {
    /// How to reach the server's administrative database.
    admin: Config,
    /// Databases given back, to empty and hand out again.
    free: Mutex<Vec<String>>,
    next: AtomicU64,
    container: Option<Container<Image>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The shared server, started if nothing holds it.
fn server() -> Result<Arc<Server>, String> {
    static SHARED: Mutex<Weak<Server>> = Mutex::new(Weak::new());
    let mut shared = lock(&SHARED);
    if let Some(server) = shared.upgrade() {
        return Ok(server);
    }
    let server = Arc::new(Server::start()?);
    *shared = Arc::downgrade(&server);
    Ok(server)
}

/// The test server, started if nothing holds it; `Err` says how to get one. The server stops
/// once nothing holds it (no [`Held`], no [`TestDatabase`], no [`crate::Memory`] that made
/// one), so a test that makes several memories one after another holds it throughout.
pub fn hold() -> Result<Held, String> {
    server().map(Held)
}

/// Keeps the test server running: see [`hold`].
pub struct Held(#[allow(dead_code)] Arc<Server>);

impl Server {
    fn start() -> Result<Self, String> {
        let (admin, container) = match std::env::var(SERVER_VAR) {
            Ok(url) => {
                let admin = url
                    .parse::<Config>()
                    .map_err(|e| format!("{SERVER_VAR} is not a Postgres URL: {e}"))?;
                (admin, None)
            }
            Err(_) => {
                let started = Image::default().with_tag("17-alpine").start().map_err(|e| {
                    format!(
                        "cannot start a Postgres container ({e}): start Docker, or set \
                         {SERVER_VAR} to a server's URL"
                    )
                })?;
                let host = started.get_host().map_err(|e| e.to_string())?.to_string();
                let port = started.get_host_port_ipv4(5432).map_err(|e| e.to_string())?;
                let mut admin = Config::new();
                admin.host(&host).port(port).user("postgres").password("postgres");
                admin.dbname("postgres");
                (admin, Some(started))
            }
        };
        Ok(Self { admin, free: Mutex::new(Vec::new()), next: AtomicU64::new(0), container })
    }

    fn connect(&self, database: &str) -> Result<Client, String> {
        let mut config = self.admin.clone();
        config.dbname(database);
        config.connect(NoTls).map_err(|e| format!("connecting to {database}: {e}"))
    }

    fn admin(&self) -> Result<Client, String> {
        self.admin.connect(NoTls).map_err(|e| format!("connecting to the server: {e}"))
    }
}

impl Drop for Server {
    /// A container goes with its databases. On someone else's server, drop the databases made.
    fn drop(&mut self) {
        if self.container.is_some() {
            return;
        }
        let Ok(mut admin) = self.admin() else { return };
        for name in lock(&self.free).drain(..) {
            let _ =
                admin.batch_execute(&format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"));
        }
    }
}

/// A database of the test server's, empty when handed out, given back when dropped.
pub struct TestDatabase {
    name: String,
    server: Arc<Server>,
}

impl TestDatabase {
    pub fn new() -> Result<Self, String> {
        let server = server()?;
        let reused = lock(&server.free).pop();
        let name = match reused {
            Some(name) => {
                let mut client = server.connect(&name)?;
                client
                    .batch_execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
                    .map_err(|e| format!("emptying {name}: {e}"))?;
                name
            }
            None => {
                let n = server.next.fetch_add(1, Ordering::Relaxed);
                let name = format!("gesta_{}_{n}", std::process::id());
                server
                    .admin()?
                    .batch_execute(&format!("CREATE DATABASE \"{name}\""))
                    .map_err(|e| format!("creating {name}: {e}"))?;
                name
            }
        };
        Ok(Self { name, server })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// A connection of its own to the database.
    pub fn connect(&self) -> Result<PgDatabase, String> {
        Ok(PgDatabase {
            client: RefCell::new(self.server.connect(&self.name)?),
            down: Cell::new(false),
            calls: Cell::new(0),
        })
    }
}

impl Drop for TestDatabase {
    fn drop(&mut self) {
        lock(&self.server.free).push(std::mem::take(&mut self.name));
    }
}

/// One connection to a [`TestDatabase`], as a projection lane's [`Database`].
pub struct PgDatabase {
    client: RefCell<Client>,
    pub(crate) down: Cell<bool>,
    pub(crate) calls: Cell<u64>,
}

impl PgDatabase {
    /// Run `statements` in one transaction, each row as a JSON object.
    fn transaction(&self, statements: &[Statement]) -> Result<Vec<Vec<Json>>, postgres::Error> {
        let mut client = self.client.borrow_mut();
        let mut transaction = client.transaction()?;
        let mut results = Vec::with_capacity(statements.len());
        for statement in statements {
            let params: Vec<Text> = statement.params.iter().map(|p| Text(p.to_text())).collect();
            let typed: Vec<(&(dyn ToSql + Sync), Type)> =
                params.iter().map(|p| (p as &(dyn ToSql + Sync), unspecified())).collect();
            let rows = transaction.query_typed(&statement.sql, &typed)?;
            results.push(rows.iter().map(row).collect::<Result<_, _>>()?);
        }
        transaction.commit()?;
        Ok(results)
    }

    /// Rows of a read, each as `to_jsonb` makes it: every column type comes back as JSON.
    pub(crate) fn query(
        &self,
        sql: &str,
        params: &[gesta_core::SqlArg],
    ) -> Result<Vec<Json>, String> {
        let wrapped = format!("SELECT to_jsonb(q) AS row FROM ({sql}) q");
        let results = self
            .transaction(&[Statement::new(wrapped, params.iter().cloned())])
            .map_err(|e| describe(&e))?;
        let rows = results.into_iter().flatten();
        Ok(rows.map(|mut row| row.get_mut("row").map(Json::take).unwrap_or_default()).collect())
    }

    /// Every table in the database's `public` schema, rows sorted: the same data reads the same
    /// whatever order it was written in.
    pub(crate) fn dump(&self) -> Result<Json, String> {
        let tables = self.query(
            "SELECT table_name AS name FROM information_schema.tables
             WHERE table_schema = 'public' ORDER BY table_name",
            &[],
        )?;
        let mut dump = serde_json::Map::new();
        for table in tables {
            let Some(name) = table.get("name").and_then(Json::as_str) else { continue };
            let mut rows = self.query(&format!("SELECT * FROM \"{name}\""), &[])?;
            rows.sort_by_cached_key(Json::to_string);
            dump.insert(name.to_string(), Json::Array(rows));
        }
        Ok(Json::Object(dump))
    }
}

impl Database for PgDatabase {
    async fn batch(&self, statements: Vec<Statement>) -> Result<Vec<Vec<Json>>, DbError> {
        self.calls.set(self.calls.get().saturating_add(1));
        if self.down.get() {
            return Err(DbError::unreachable("injected outage: the database is down"));
        }
        self.transaction(&statements).map_err(|error| classify(&error))
    }
}

/// A Postgres error as the lane reads it: by SQLSTATE, table and column; with no code, the
/// connection failed.
fn classify(error: &postgres::Error) -> DbError {
    match error.as_db_error() {
        Some(db) => {
            DbError::postgres(Some(db.code().code()), db.table(), db.column(), describe(error))
        }
        None => DbError::postgres(None, None, None, describe(error)),
    }
}

fn describe(error: &postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => format!("{}: {}", db.code().code(), db.message()),
        None => error.to_string(),
    }
}

/// A row as a JSON object: the types gesta reads back (its fence's positions and names) and
/// the common scalars; any other type reads as `null`.
fn row(row: &Row) -> Result<Json, postgres::Error> {
    let mut object = serde_json::Map::new();
    for (index, column) in row.columns().iter().enumerate() {
        let value = match *column.type_() {
            Type::INT2 => row.try_get::<_, Option<i16>>(index)?.map(Json::from),
            Type::INT4 => row.try_get::<_, Option<i32>>(index)?.map(Json::from),
            Type::INT8 => row.try_get::<_, Option<i64>>(index)?.map(Json::from),
            Type::FLOAT4 => row.try_get::<_, Option<f32>>(index)?.map(|x| Json::from(f64::from(x))),
            Type::FLOAT8 => row.try_get::<_, Option<f64>>(index)?.map(Json::from),
            Type::BOOL => row.try_get::<_, Option<bool>>(index)?.map(Json::from),
            Type::TEXT | Type::VARCHAR | Type::NAME | Type::BPCHAR => {
                row.try_get::<_, Option<String>>(index)?.map(Json::from)
            }
            Type::JSON | Type::JSONB => row.try_get::<_, Option<Json>>(index)?,
            _ => None,
        };
        object.insert(column.name().to_string(), value.unwrap_or_default());
    }
    Ok(Json::Object(object))
}

/// A parameter sent in text format, whatever type the statement declares for it.
#[derive(Debug)]
struct Text(Option<String>);

impl ToSql for Text {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut postgres::types::private::BytesMut,
    ) -> Result<IsNull, Box<dyn StdError + Sync + Send>> {
        match &self.0 {
            None => Ok(IsNull::Yes),
            Some(text) => {
                out.extend_from_slice(text.as_bytes());
                Ok(IsNull::No)
            }
        }
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    fn encode_format(&self, _: &Type) -> Format {
        Format::Text
    }

    to_sql_checked!();
}

/// A parameter type the server infers: OID 0, "unspecified" in the protocol.
fn unspecified() -> Type {
    Type::new("unspecified".into(), 0, Kind::Pseudo, "pg_catalog".into())
}
