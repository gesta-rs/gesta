//! Direct Postgres. Match the Worker's text parameters and SQLSTATE classification.

use std::error::Error as StdError;

use bytes::BytesMut;
use gesta_core::{Json, Statement};
use gesta_host::{
    HostError,
    archive::sha256_hex,
    projections::{Database, DbError},
};
use tokio_postgres::{
    Config, NoTls, Row,
    config::SslMode,
    types::{Format, IsNull, Kind, ToSql, Type, to_sql_checked},
};

use crate::{CALL_TIMEOUT, failure};

pub struct Postgres(Config);

impl Postgres {
    pub(super) fn parse(url: &str) -> Result<Self, HostError> {
        let config: Config = url.parse().map_err(|_| failure("invalid Postgres configuration"))?;
        if config.get_hosts().is_empty()
            || config.get_dbname().is_none_or(str::is_empty)
            || config.get_user().is_none_or(str::is_empty)
        {
            return Err(failure("Postgres requires explicit host, database and user"));
        }
        if config.get_ssl_mode() == SslMode::Require {
            return Err(failure("this Postgres connector does not support mandatory TLS"));
        }
        Ok(Self(config))
    }

    pub(super) fn identity(&self) -> String {
        let c = &self.0;
        // Exclude passwords and pool settings; search_path can be set via options.
        let endpoint = format!(
            "{:?}",
            (
                c.get_hosts(),
                c.get_hostaddrs(),
                c.get_ports(),
                c.get_dbname(),
                c.get_user(),
                c.get_options()
            )
        );
        sha256_hex(endpoint.as_bytes())
    }

    pub async fn query(&self, statement: &Statement) -> Result<Vec<Json>, HostError> {
        Ok(self
            .run(std::slice::from_ref(statement))
            .await
            .map_err(failure)?
            .pop()
            .unwrap_or_default())
    }

    async fn run(&self, statements: &[Statement]) -> Result<Vec<Vec<Json>>, DbError> {
        tokio::time::timeout(CALL_TIMEOUT, async {
            let (mut client, connection) = self
                .0
                .connect(NoTls)
                .await
                .map_err(|_| DbError::unreachable("Postgres connection failed"))?;
            // A timeout or a cancelled request drops the socket, not just its client.
            let _driver = Driver(tokio::spawn(connection));
            let tx = client.transaction().await.map_err(|e| classify(&e))?;
            let mut results = Vec::with_capacity(statements.len());
            for statement in statements {
                let params: Vec<Text> =
                    statement.params.iter().map(|p| Text(p.to_text())).collect();
                let typed: Vec<(&(dyn ToSql + Sync), Type)> =
                    params.iter().map(|p| (p as &(dyn ToSql + Sync), unspecified())).collect();
                let rows =
                    tx.query_typed(&statement.sql, &typed).await.map_err(|e| classify(&e))?;
                results.push(
                    rows.iter()
                        .map(row)
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| classify(&e))?,
                );
            }
            tx.commit().await.map_err(|e| classify(&e))?;
            Ok(results)
        })
        .await
        .map_err(|_| DbError::unreachable("Postgres batch timed out"))?
    }
}

struct Driver(tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Database for Postgres {
    async fn batch(&self, statements: Vec<Statement>) -> Result<Vec<Vec<Json>>, DbError> {
        self.run(&statements).await
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_survives_password_rotation_but_not_database_rebinding() {
        let id = |url| Postgres::parse(url).unwrap().identity();
        let first = id("postgres://user:first@localhost/a");
        assert_eq!(first, id("postgres://user:second@localhost/a"));
        assert_ne!(first, id("postgres://user:first@localhost/b"));
        assert!(Postgres::parse("https://user:first@localhost/a").is_err());
    }
}
