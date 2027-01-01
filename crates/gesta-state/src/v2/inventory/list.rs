use super::{
    Binding, Failure, address, bad_request, binding, by_address, conflict, metadata, refuse,
};
use crate::http::{Request, Response};
use crate::sql::{Sql, SqlError, Value};
use crate::valid_name;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor<'a> {
    after: &'a str,
    filter: &'a str,
    membership_generation: u64,
}

impl Cursor<'_> {
    fn encode(&self) -> Result<String, SqlError> {
        let bytes = serde_json::to_vec(self).map_err(|e| SqlError(e.to_string()))?;
        Ok(URL_SAFE_NO_PAD.encode(bytes))
    }
}

#[derive(Serialize)]
struct Page {
    items: Vec<Binding>,
    next: Option<String>,
}

pub(super) fn page(sql: &impl Sql, req: &Request) -> Result<Response, Failure> {
    let meta = metadata(sql)?;
    let limit = req
        .query_value("limit")
        .unwrap_or("256")
        .parse::<usize>()
        .ok()
        .filter(|limit| (1..=256).contains(limit))
        .ok_or_else(|| refuse(400, "invalid_limit"))?;
    let filter = req.query_value("filter").unwrap_or("all");
    let restart = || conflict("restart");
    let bytes;
    let after = if let Some(token) = req.query_value("cursor") {
        if token.len() > 512 {
            return Err(restart());
        }
        bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| restart())?;
        let cursor: Cursor<'_> = serde_json::from_slice(&bytes).map_err(|_| restart())?;
        if cursor.filter != filter
            || cursor.membership_generation != meta.membership_generation
            || cursor.encode()? != token
        {
            return Err(restart());
        }
        let parts = address(cursor.after).ok_or_else(restart)?;
        if by_address(sql, &meta, cursor.after)?.is_none() {
            return Err(restart());
        }
        Some(parts)
    } else {
        None
    };
    let project = match filter {
        "all" | "live" => None,
        _ => {
            let name = filter
                .strip_prefix("project:")
                .filter(|n| valid_name(n))
                .ok_or_else(bad_request)?;
            if after.is_some_and(|(project, _, _)| project != name) {
                return Err(restart());
            }
            Some(name)
        }
    };
    // Compare segments, not the printed address: '-' sorts before '/'. Start a project
    // scan at that project's lower bound, even on its first page. '~' sorts after
    // every valid name, so both filtered and unfiltered scans use index bounds.
    let (p, s, t) = after.unwrap_or((project.unwrap_or_default(), "", ""));
    let rows = sql.query(
        "SELECT address, project, stack, stage, locator, registered_at, binding_generation
         FROM v2_bindings WHERE retired=0 AND (project_name, stack_name, stage_name) > (?1, ?2, ?3)
           AND project_name <= ?4
         ORDER BY project_name, stack_name, stage_name LIMIT ?5",
        &[
            Value::text(p),
            Value::text(s),
            Value::text(t),
            Value::text(project.unwrap_or("~")),
            Value::int(limit as u64 + 1),
        ],
    )?;
    let more = rows.len() > limit;
    let items = rows
        .into_iter()
        .take(limit)
        .map(|row| binding(row, &meta.store))
        .collect::<Result<Vec<_>, _>>()?;
    let next = match (more, items.last()) {
        (true, Some(last)) => Some(
            Cursor {
                after: &last.address,
                filter,
                membership_generation: meta.membership_generation,
            }
            .encode()?,
        ),
        _ => None,
    };
    Ok(Response::json(200, &Page { items, next }))
}
