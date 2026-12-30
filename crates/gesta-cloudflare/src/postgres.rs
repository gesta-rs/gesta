//! Postgres through Hyperdrive: where an object's drain applies a `pg:` lane (the `postgres`
//! feature). See `gesta_host::projections` for what a lane does; this is its [`Database`].
//!
//! A delivery connects through the binding when its first batch runs: `hyperdrive.connect()`,
//! then tokio-postgres's `connect_raw` with `PassthroughTls` (Hyperdrive holds the TLS to the
//! origin). Each batch is `BEGIN`, its statements, `COMMIT`, all through `query_typed`, so no
//! statement is prepared (Hyperdrive's pooling keeps none), and every parameter goes as text
//! with no declared type ([`gesta_core::SqlArg::to_text`]), so the server reads it as its place
//! in the statement needs. The connection ends with the delivery.

use std::{
    cell::{Cell, RefCell},
    error::Error as StdError,
    pin::pin,
    time::Duration,
};

use bytes::BytesMut;
use futures_util::future::{Either, select};
use gesta_core::{Json, Statement};
use gesta_host::{
    Lane, LaneReport,
    projections::{self, Database, DbError, Schema},
};
use tokio_postgres::{
    Client, Config, Row,
    types::{Format, IsNull, Kind, ToSql, Type, to_sql_checked},
};
use worker::{Delay, Env, postgres_tls::PassthroughTls};

/// How long [`query`] waits to connect, and then for its rows.
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// Run one statement on the Postgres database bound (through Hyperdrive) as `name`, and return
/// its rows as JSON objects: how a Worker reads a Postgres projection back. Parameters go as
/// text with no declared type, as a lane sends them (`$1`, `$2`, …). Errors never show the
/// connection string.
pub async fn query(env: &Env, name: &str, statement: &Statement) -> Result<Vec<Json>, String> {
    let client = match within(QUERY_TIMEOUT, connect(env, name)).await {
        Some(connected) => connected?,
        None => return Err(format!("no answer connecting in {} ms", QUERY_TIMEOUT.as_millis())),
    };
    let params: Vec<Text> = statement.params.iter().map(|p| Text(p.to_text())).collect();
    let typed: Vec<(&(dyn ToSql + Sync), Type)> =
        params.iter().map(|p| (p as &(dyn ToSql + Sync), unspecified())).collect();
    let rows = match within(QUERY_TIMEOUT, client.query_typed(&statement.sql, &typed)).await {
        Some(rows) => rows.map_err(|e| describe(&e))?,
        None => return Err(format!("no rows in {} ms", QUERY_TIMEOUT.as_millis())),
    };
    rows.iter().map(row).collect::<Result<_, _>>().map_err(|e| describe(&e))
}

/// Apply a `pg:` lane to the database bound (through Hyperdrive) as `name`.
pub(crate) async fn apply_lane(
    env: &Env,
    name: &str,
    schema: &Schema<'_>,
    lane: &Lane,
    timeout: Duration,
    #[cfg(feature = "local-observe")] observed: gesta_host::observe::Lane,
) -> LaneReport {
    let db = Pg { env, name, timeout, client: RefCell::new(None), lost: Cell::new(false) };
    #[cfg(not(feature = "local-observe"))]
    {
        projections::apply_lane(&db, schema, lane).await
    }
    #[cfg(feature = "local-observe")]
    {
        projections::apply_lane_observed(&db, schema, lane, |entries| {
            Some(crate::observe::send(observed, entries))
        })
        .await
    }
}

struct Pg<'a> {
    env: &'a Env,
    name: &'a str,
    timeout: Duration,
    /// The delivery's connection, made by its first batch.
    client: RefCell<Option<Client>>,
    /// A batch ran out of time or lost the connection: the rest of the delivery is unreachable.
    lost: Cell<bool>,
}

impl Database for Pg<'_> {
    async fn batch(&self, statements: Vec<Statement>) -> Result<Vec<Vec<Json>>, DbError> {
        if self.lost.get() {
            return Err(DbError::unreachable("the connection was lost earlier in this delivery"));
        }
        let client = self.client.borrow_mut().take();
        let client = match client {
            Some(client) => client,
            None => match within(self.timeout, connect(self.env, self.name)).await {
                Some(Ok(client)) => client,
                // Anything before the connection is made is unreachable, whatever its kind.
                Some(Err(error)) => return Err(DbError::unreachable(error)),
                None => return Err(self.timed_out("connecting")),
            },
        };
        match within(self.timeout, transaction(&client, &statements)).await {
            Some(Ok(rows)) => {
                *self.client.borrow_mut() = Some(client);
                Ok(rows)
            }
            Some(Err(error)) if error.as_db_error().is_some() && !client.is_closed() => {
                // A refused transaction must be rolled back before the connection runs another
                // (25P02).
                match within(self.timeout, client.query_typed("ROLLBACK", &[])).await {
                    Some(Ok(_)) => *self.client.borrow_mut() = Some(client),
                    _ => self.lost.set(true),
                }
                Err(classify(&error))
            }
            Some(Err(error)) => {
                self.lost.set(true);
                Err(classify(&error))
            }
            None => Err(self.timed_out("running a batch")),
        }
    }
}

impl Pg<'_> {
    fn timed_out(&self, doing: &str) -> DbError {
        self.lost.set(true);
        DbError::unreachable(format!("no answer {doing} in {} ms", self.timeout.as_millis()))
    }
}

/// `future`'s output, or `None` once `timeout` passed.
async fn within<T>(timeout: Duration, future: impl Future<Output = T>) -> Option<T> {
    match select(pin!(future), pin!(Delay::from(timeout))).await {
        Either::Left((output, _)) => Some(output),
        Either::Right(((), _)) => None,
    }
}

/// Connect through Hyperdrive binding `name`. Errors never show the connection string.
async fn connect(env: &Env, name: &str) -> Result<Client, String> {
    let hyperdrive = env.hyperdrive(name).map_err(|e| format!("Hyperdrive binding {name}: {e}"))?;
    let config: Config = hyperdrive
        .connection_string()
        .parse()
        .map_err(|_| format!("Hyperdrive binding {name}'s connection string does not parse"))?;
    let socket = hyperdrive.connect().map_err(|e| format!("opening a socket: {e}"))?;
    let (client, connection) =
        config.connect_raw(socket, PassthroughTls).await.map_err(|e| format!("signing in: {e}"))?;
    worker::wasm_bindgen_futures::spawn_local(async move {
        if connection.await.is_err() {
            crate::console::error("gesta.postgres.disconnected");
        }
    });
    Ok(client)
}

async fn transaction(
    client: &Client,
    statements: &[Statement],
) -> Result<Vec<Vec<Json>>, tokio_postgres::Error> {
    client.query_typed("BEGIN", &[]).await?;
    let mut results = Vec::with_capacity(statements.len());
    for statement in statements {
        let params: Vec<Text> = statement.params.iter().map(|p| Text(p.to_text())).collect();
        let typed: Vec<(&(dyn ToSql + Sync), Type)> =
            params.iter().map(|p| (p as &(dyn ToSql + Sync), unspecified())).collect();
        let rows = client.query_typed(&statement.sql, &typed).await?;
        results.push(rows.iter().map(row).collect::<Result<_, _>>()?);
    }
    client.query_typed("COMMIT", &[]).await?;
    Ok(results)
}

/// A Postgres error as the lane reads it: by SQLSTATE, table and column; with no code, the
/// connection failed.
fn classify(error: &tokio_postgres::Error) -> DbError {
    match error.as_db_error() {
        Some(db) => {
            DbError::postgres(Some(db.code().code()), db.table(), db.column(), describe(error))
        }
        None => DbError::postgres(None, None, None, describe(error)),
    }
}

/// An error for people: the server's SQLSTATE and message, or the client's.
fn describe(error: &tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => format!("{}: {}", db.code().code(), db.message()),
        None => error.to_string(),
    }
}

/// A row as a JSON object: the types gesta reads back (its fence's positions and names) and
/// the common scalars; any other type reads as `null`.
fn row(row: &Row) -> Result<Json, tokio_postgres::Error> {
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
        out: &mut BytesMut,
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
