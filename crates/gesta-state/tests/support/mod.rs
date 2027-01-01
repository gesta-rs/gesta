use gesta_state::sql::{Row, Sql, SqlError, Value};
use rusqlite::{Connection, params_from_iter, types::ValueRef};

pub struct Db(pub Connection);

fn sql_error(error: rusqlite::Error) -> SqlError {
    SqlError(error.to_string())
}

impl Sql for Db {
    fn query(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>, SqlError> {
        let params = params_from_iter(params.iter().map(|value| -> &dyn rusqlite::ToSql {
            match value {
                Value::Null => &rusqlite::types::Null,
                Value::Integer(i) => i,
                Value::Real(f) => f,
                Value::Text(s) => s,
                Value::Blob(b) => b,
            }
        }));
        let mut stmt = self.0.prepare(sql).map_err(sql_error)?;
        let count = stmt.column_count();
        stmt.query_map(params, |row| {
            (0..count)
                .map(|index| {
                    Ok(match row.get_ref(index)? {
                        ValueRef::Null => Value::Null,
                        // Exercise the Durable Object numeric representation too.
                        ValueRef::Integer(i) => Value::Real(i as f64),
                        ValueRef::Real(f) => Value::Real(f),
                        ValueRef::Text(s) => Value::text(std::str::from_utf8(s).unwrap()),
                        ValueRef::Blob(b) => Value::Blob(b.to_vec()),
                    })
                })
                .collect()
        })
        .map_err(sql_error)?
        .collect::<Result<_, _>>()
        .map_err(sql_error)
    }
}
