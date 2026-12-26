use gesta_core::{Json, SqlArg, Statement};
use rusqlite::types::{ToSqlOutput, ValueRef};

fn value(arg: &SqlArg) -> ToSqlOutput<'_> {
    ToSqlOutput::Borrowed(match arg {
        SqlArg::Null => ValueRef::Null,
        SqlArg::Integer(n) => ValueRef::Integer(*n),
        SqlArg::Real(x) => ValueRef::Real(*x),
        SqlArg::Text(text) => ValueRef::Text(text.as_bytes()),
    })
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

/// Run projection statements in the caller's transaction, returning each one's rows as D1 does.
pub fn run(
    conn: &rusqlite::Connection,
    statements: &[Statement],
) -> Result<Vec<Vec<Json>>, String> {
    let mut results = Vec::with_capacity(statements.len());
    for statement in statements {
        let mut prepared = conn.prepare(&statement.sql).map_err(|e| e.to_string())?;
        let params = rusqlite::params_from_iter(statement.params.iter().map(value));
        let mut rows = prepared.query(params).map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            let mut object = serde_json::Map::new();
            for index in 0..row.as_ref().column_count() {
                let column = row.as_ref().column_name(index).map_err(|e| e.to_string())?;
                let cell = row.get_ref(index).map_err(|e| e.to_string())?;
                object.insert(column.to_string(), json(cell));
            }
            out.push(Json::Object(object));
        }
        results.push(out);
    }
    Ok(results)
}
