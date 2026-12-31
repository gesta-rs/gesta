//! The store in process, on rusqlite: the front, the index and one in-memory database per stage
//! object. Each message runs in a separate transaction. Drop a [`Queue`] to restart
//! the coordinator without resetting either authority.

mod queue;

pub use queue::{Barrier, Queue};

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::Connection;
use rusqlite::types::{Value as SqliteValue, ValueRef};

use crate::front::{Route, route};
use crate::http::{Request, Response};
use crate::sql::{Row, Sql, SqlError, Value};
use crate::wire::ErrorBody;
use crate::{index, stage};

/// An in-memory store. `Send`, so tests can share it across threads behind a mutex.
pub struct Server {
    secret: String,
    registered: bool,
    stages: RefCell<BTreeMap<String, Database>>,
    index: Database,
    /// A fixed clock, or the system's.
    now: Cell<Option<u64>>,
    config: stage::Config,
}

impl Server {
    /// A store whose token is `secret`, on the system clock.
    pub fn new(secret: impl Into<String>) -> Self {
        Self {
            secret: secret.into(),
            registered: false,
            stages: RefCell::new(BTreeMap::new()),
            index: Database::open(),
            now: Cell::new(None),
            config: stage::Config::default(),
        }
    }

    /// An isolated protocol 2 store. This server never accepts legacy requests.
    pub fn new_v2(secret: impl Into<String>) -> Self {
        Self { registered: true, ..Self::new(secret) }
    }

    /// Keep the version log as `config` says.
    #[must_use]
    pub fn with_config(mut self, config: stage::Config) -> Self {
        self.config = config;
        self
    }

    /// Fix the clock at `ms`.
    pub fn set_now(&self, ms: u64) {
        self.now.set(Some(ms));
    }

    /// Move a fixed clock forward (fixing it at the system's time first if it is not).
    pub fn advance(&self, ms: u64) {
        self.now.set(Some(self.now().saturating_add(ms)));
    }

    pub fn now(&self) -> u64 {
        self.now.get().unwrap_or_else(|| {
            let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
    }

    /// Serve one request as the Worker would.
    pub fn serve(&self, request: &Request) -> Response {
        let mut reply = self.begin(request);
        while self.registered && reply.status == 202 {
            let Ok(rpc) = crate::v2::continuation(&reply) else {
                return crate::v2::unavailable();
            };
            reply = self.participate(&rpc);
        }
        reply
    }

    fn begin(&self, request: &Request) -> Response {
        let route = if self.registered { crate::front::route_v2 } else { route };
        match route(request, Some(&self.secret)) {
            Route::Respond(response) => response,
            Route::Index if self.registered => {
                let routed = match crate::v2::writer::routed(request) {
                    Ok(routed) => routed,
                    Err(reply) => return reply,
                };
                let reply =
                    self.index.run(|sql| crate::v2::index(sql, &routed.request, self.now()));
                routed.forward(reply)
            }
            Route::Index => self.index.run(|sql| index::handle(sql, request)),
            Route::Stage { stack, stage, register } => {
                if register {
                    let listed = self
                        .index
                        .run(|sql| index::handle(sql, &index::register_request(&stack, &stage)));
                    if listed.status != 204 {
                        return listed;
                    }
                }
                let now = self.now();
                let mut stages = self.stages.borrow_mut();
                let database =
                    stages.entry(format!("{stack}/{stage}")).or_insert_with(Database::open);
                database.run(|sql| stage::handle(sql, now, &self.config, request))
            }
        }
    }

    /// Execute one trusted continuation in one transaction. Tests may delay or
    /// duplicate this message independently of the public request.
    pub fn participate(&self, rpc: &crate::v2::writer::Rpc) -> Response {
        if !self.registered {
            return crate::front::not_found();
        }
        let invoke = |sql: &Database| crate::v2::writer::participant(sql, rpc, self.now());
        match &rpc.locator {
            None => self.index.run(invoke),
            Some(locator) => self
                .stages
                .borrow_mut()
                .entry(locator.clone())
                .or_insert_with(Database::open)
                .run(invoke),
        }
    }

    /// Whether the stage object `name` (`{stack}/{stage}`) has created any table.
    pub fn has_storage(&self, name: &str) -> bool {
        self.stages.borrow().get(name).is_some_and(|database| {
            database
                .query("SELECT name FROM sqlite_master WHERE type = 'table'", &[])
                .is_ok_and(|rows| !rows.is_empty())
        })
    }

    /// Inspect committed test state without creating a missing object. `None` selects
    /// the index. For a registered stage use its immutable locator.
    pub fn inspect(&self, locator: Option<&str>, sql: &str) -> Result<Vec<Row>, SqlError> {
        let stages = self.stages.borrow();
        let database = match locator {
            Some(name) => stages.get(name).ok_or_else(|| SqlError("missing stage".into()))?,
            None => &self.index,
        };
        if !database.conn()?.prepare_cached(sql).map_err(err)?.readonly() {
            return Err(SqlError("inspection requires a read-only statement".into()));
        }
        database.query(sql, &[])
    }

    /// Run `sql` directly on the stage object `name`, behind the protocol's back.
    pub fn raw(&self, name: &str, sql: &str) -> Result<(), SqlError> {
        let mut stages = self.stages.borrow_mut();
        stages.entry(name.to_owned()).or_insert_with(Database::open).exec(sql, &[])
    }
}

/// One object's database.
pub(crate) struct Database {
    conn: Option<Connection>,
}

fn err(error: rusqlite::Error) -> SqlError {
    SqlError(error.to_string())
}

impl Database {
    pub(crate) fn open() -> Self {
        Self { conn: Connection::open_in_memory().ok() }
    }

    fn conn(&self) -> Result<&Connection, SqlError> {
        self.conn.as_ref().ok_or_else(|| SqlError("the database did not open".into()))
    }

    /// Run `work` in one transaction: committed on `Ok`, rolled back on `Err` (answered 500).
    fn run(&self, work: impl FnOnce(&Self) -> Result<Response, SqlError>) -> Response {
        let result =
            self.conn().and_then(|conn| conn.execute_batch("BEGIN IMMEDIATE").map_err(err));
        let result = result.and_then(|()| work(self)).and_then(|response| {
            self.conn()?.execute_batch("COMMIT").map_err(err)?;
            Ok(response)
        });
        result.unwrap_or_else(|error| {
            if let Ok(conn) = self.conn() {
                let _ = conn.execute_batch("ROLLBACK");
            }
            Response::error(500, &ErrorBody::new("internal", error.to_string()))
        })
    }
}

impl Sql for Database {
    fn query(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>, SqlError> {
        let conn = self.conn()?;
        let mut statement = conn.prepare_cached(sql).map_err(err)?;
        let columns = statement.column_count();
        let values: Vec<SqliteValue> = params.iter().map(to_sqlite).collect();
        let mut rows = statement.query(rusqlite::params_from_iter(values.iter())).map_err(err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(err)? {
            let mut values = Vec::with_capacity(columns);
            for index in 0..columns {
                values.push(from_sqlite(row.get_ref(index).map_err(err)?));
            }
            out.push(values);
        }
        Ok(out)
    }
}

fn to_sqlite(value: &Value) -> SqliteValue {
    match value {
        Value::Null => SqliteValue::Null,
        Value::Integer(i) => SqliteValue::Integer(*i),
        Value::Real(f) => SqliteValue::Real(*f),
        Value::Text(s) => SqliteValue::Text(s.clone()),
        Value::Blob(b) => SqliteValue::Blob(b.clone()),
    }
}

fn from_sqlite(value: ValueRef<'_>) -> Value {
    match value {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::Integer(i),
        ValueRef::Real(f) => Value::Real(f),
        ValueRef::Text(t) => Value::Text(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) => Value::Blob(b.to_vec()),
    }
}
