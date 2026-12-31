use super::*;
use crate::sql::Row;

fn limit(value: Option<u64>) -> Result<usize> {
    value
        .filter(|n| (1..=256).contains(n))
        .map(|n| n as usize)
        .ok_or_else(|| refuse(400, "invalid_limit"))
}

// Fetch one lookahead row. If the byte bound wins, resume at the last row actually
// returned, not the last row fetched. Leave room for the base64url cursor and framing.
fn page(
    rows: Vec<Row>,
    limit: usize,
    decode: impl Fn(&[Value]) -> Result<Json>,
    continuation: impl FnOnce(&Json) -> Result<String>,
) -> Result<Response> {
    let mut body = br#"{"entries":["#.to_vec();
    let mut last = None;
    let mut more = rows.len() > limit;
    for row in rows.iter().take(limit) {
        let entry = decode(row)?;
        let start = body.len();
        if last.is_some() {
            body.push(b',');
        }
        serde_json::to_writer(&mut body, &entry).map_err(|_| corrupt())?;
        if body.len() > 65_536 - 256 {
            body.truncate(start);
            more = true;
            break;
        }
        last = Some(entry);
    }
    let next = if more { Some(continuation(last.as_ref().ok_or_else(corrupt)?)?) } else { None };
    body.extend_from_slice(br#"],"next":"#);
    serde_json::to_writer(&mut body, &next).map_err(|_| corrupt())?;
    body.push(b'}');
    Ok(Response { status: 200, content_type: "application/json".into(), body })
}

// The frozen projection pins the approved intent digest. Join only its admission
// length, never the (potentially large) sealed records of the other dispatches.
fn dispatches(
    sql: &impl Sql,
    stage: &str,
    operation: &str,
    start: &str,
    inclusive: bool,
    count: usize,
) -> Result<Vec<Row>> {
    Ok(sql.query(
        "SELECT d.dispatch,d.resource,d.instance,d.action,d.requires_id,d.intent,o.size
         FROM v2_dispatches d LEFT JOIN v2_objects o
           ON o.stage=?1 AND o.id=d.intent AND o.kind='approved_intent'
         WHERE d.operation=?2 AND d.dispatch>=?3 AND (?4 OR d.dispatch>?3)
         ORDER BY d.dispatch LIMIT ?5",
        &[
            Value::text(stage),
            Value::text(operation),
            Value::text(start),
            Value::int(u64::from(inclusive)),
            Value::int(count as u64),
        ],
    )?)
}

fn plan_entry(row: &[Value]) -> Result<Json> {
    let [
        Value::Text(key),
        Value::Text(resource),
        Value::Text(instance),
        Value::Text(action),
        requires,
        Value::Text(version),
        size,
    ] = row
    else {
        return Err(corrupt().into());
    };
    let length = size.as_u64().ok_or_else(corrupt)?;
    let requires = match requires {
        Value::Null => None,
        Value::Text(id) => Some(id),
        _ => return Err(corrupt().into()),
    };
    Ok(json!({"key":key, "value":{
        "action":action, "instance":instance, "resource":resource, "requires":requires,
        "intent":{"length":length,"version":version}
    }}))
}

pub(super) fn dispatch(sql: &impl Sql, stage: &str, operation: &str, key: &str) -> Result<Json> {
    let rows = dispatches(sql, stage, operation, key, true, 1)?;
    let row = rows
        .first()
        .filter(|row| row.first().and_then(Value::as_str) == Some(key))
        .ok_or_else(|| conflict("not_reachable"))?;
    plan_entry(row)
}

pub(super) fn plan(sql: &impl Sql, stage: &str, operation: &str, body: &Json) -> Result<Response> {
    let limit = limit(body["limit"].as_u64())?;
    let after = if body["after"].is_null() { "" } else { id(&body["after"])? };
    let rows = dispatches(sql, stage, operation, after, false, limit + 1)?;
    page(rows, limit, plan_entry, |last| Ok(id(&last["key"])?.into()))
}

// Seek to the child containing `after`, then visit only enough right siblings
// to fill the page and one lookahead. Admission bounds depth and forbids empty
// children, so each sibling contributes at least one entry.
fn evidence_rows(
    sql: &impl Sql,
    stage: &str,
    node: &str,
    mut after: Option<&str>,
    count: usize,
    rows: &mut Vec<Row>,
) -> Result<()> {
    let entries = sql.query(
        "SELECT minimum,child,entry FROM v2_object_paths
         WHERE stage=?1 AND kind='evidence_index' AND page=?2
           AND minimum>=COALESCE((
             SELECT minimum FROM v2_object_paths
             WHERE stage=?1 AND kind='evidence_index' AND page=?2 AND minimum<=?3
             ORDER BY minimum DESC LIMIT 1
           ),'')
         ORDER BY minimum LIMIT ?4",
        &[
            Value::text(stage),
            Value::text(node),
            Value::text(after.unwrap_or("")),
            Value::int((count - rows.len() + usize::from(after.is_some())) as u64),
        ],
    )?;
    if entries.is_empty() {
        return Err(corrupt().into());
    }
    for row in entries {
        match row.as_slice() {
            [_, Value::Text(child), Value::Null] => {
                evidence_rows(sql, stage, child, after.take(), count, rows)?;
            }
            [Value::Text(key), Value::Null, Value::Blob(_)] => {
                if let Some(cursor) = after.take() {
                    if key != cursor {
                        return Err(conflict("stale_cursor"));
                    }
                } else {
                    rows.push(row);
                }
            }
            _ => return Err(corrupt().into()),
        }
        if rows.len() == count {
            break;
        }
    }
    Ok(())
}

pub(super) fn evidence_index(
    sql: &impl Sql,
    stage: &str,
    root: &str,
    body: &Json,
) -> Result<Response> {
    let limit = limit(body["limit"].as_u64())?;
    let after = if body["after"].is_null() { None } else { Some(id(&body["after"])?) };
    let mut rows = Vec::new();
    evidence_rows(sql, stage, root, after, limit + 1, &mut rows)?;
    page(
        rows,
        limit,
        |row| storage::decode(row.get(2).ok_or_else(corrupt)?),
        |last| Ok(id(&last["key"])?.into()),
    )
}

pub(super) fn resolutions(sql: &impl Sql, op: &str, body: &Json) -> Result<Response> {
    let count = limit(body["limit"].as_u64())?;
    let after = if body["after"].is_null() { "" } else { id(&body["after"])? };
    if body["root"].is_null() {
        return Ok(Response::json(200, &json!({"entries":[],"next":null,"releases":[]})));
    }
    let rows = sql.query(
        "SELECT r.dispatch,r.entry,h.receipt FROM v2_resolutions r
        LEFT JOIN v2_reductions h USING(operation,dispatch)
        WHERE r.operation=?1 AND r.dispatch>?2 ORDER BY r.dispatch LIMIT ?3",
        &[Value::text(op), Value::text(after), Value::int(count as u64 + 1)],
    )?;
    let mut entries = Vec::new();
    let mut releases = Vec::new();
    let mut size = 128;
    for row in rows.iter().take(count) {
        let [Value::Text(key), Value::Text(entry), receipt] = row.as_slice() else {
            return Err(corrupt().into());
        };
        size += entry.len()
            + key.len()
            + 32
            + match receipt {
                Value::Blob(data) => data.len() + 1,
                _ => 0,
            };
        if size > 65536 {
            break;
        }
        entries.push(
            json!({"key":key,"value":serde_json::from_str::<Json>(entry).map_err(|_|corrupt())?}),
        );
        if *receipt != Value::Null {
            releases.push(storage::decode::<Json>(receipt)?);
        }
    }
    let next = if entries.len() < rows.len() {
        Some(id(&entries.last().ok_or_else(corrupt)?["key"])?)
    } else {
        None
    };
    Ok(Response::json(200, &json!({"entries":entries,"next":next,"releases":releases})))
}

pub(super) fn obligations(sql: &impl Sql, operation: &str, body: &Json) -> Result<Response> {
    let limit = limit(body["limit"].as_u64())?;
    let after = if body["after"].is_null() { "" } else { id(&body["after"])? };
    let rows = sql.query(
        "SELECT entry FROM v2_obligations WHERE operation=?1 AND resource>?2
         ORDER BY resource LIMIT ?3",
        &[Value::text(operation), Value::text(after), Value::int(limit as u64 + 1)],
    )?;
    page(rows, limit, decode_entry, |last| Ok(id(&last["key"])?.into()))
}

fn decode_entry(row: &[Value]) -> Result<Json> {
    let [Value::Text(entry)] = row else { return Err(corrupt().into()) };
    Ok(serde_json::from_str(entry).map_err(|_| corrupt())?)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor<'a> {
    #[serde(borrow)]
    after: [&'a str; 2],
    root: &'a str,
}

impl Cursor<'_> {
    fn encode(&self) -> Result<String> {
        Ok(URL_SAFE_NO_PAD.encode(serde_json::to_vec(self).map_err(|_| corrupt())?))
    }
}

pub(super) fn journal(
    sql: &impl Sql,
    operation: &str,
    root: &str,
    query: Option<&str>,
) -> Result<Response> {
    let mut count = None;
    let mut token = None;
    for pair in query.into_iter().flat_map(|q| q.split('&')) {
        match pair.split_once('=') {
            Some(("limit", value)) if count.is_none() => count = Some(limit(value.parse().ok())?),
            Some(("cursor", value)) if token.is_none() => token = Some(value),
            _ => return Err(bad_request()),
        }
    }
    let limit = count.unwrap_or(256);
    super::journal::schema(sql)?;
    let bytes;
    let [resource, dispatch] = if let Some(token) = token {
        let restart = || conflict("restart");
        if token.len() > 256 {
            return Err(restart());
        }
        bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| restart())?;
        let cursor: Cursor<'_> = serde_json::from_slice(&bytes).map_err(|_| restart())?;
        if cursor.root != root
            || !cursor.after.iter().all(|key| valid(key, 32))
            || cursor.encode()? != token
        {
            return Err(restart());
        }
        if sql
            .query(
                "SELECT 1 FROM v2_journal WHERE operation=?1 AND resource=?2 AND dispatch=?3",
                &[
                    Value::text(operation),
                    Value::text(cursor.after[0]),
                    Value::text(cursor.after[1]),
                ],
            )?
            .is_empty()
        {
            return Err(restart());
        }
        cursor.after
    } else {
        ["", ""]
    };
    let rows = sql.query(
        "SELECT entry FROM v2_journal WHERE operation=?1 AND (resource,dispatch)>(?2,?3)
         ORDER BY resource,dispatch LIMIT ?4",
        &[
            Value::text(operation),
            Value::text(resource),
            Value::text(dispatch),
            Value::int(limit as u64 + 1),
        ],
    )?;
    page(rows, limit, decode_entry, |last| {
        Cursor { after: [id(&last["resource"])?, id(&last["dispatch"])?], root }.encode()
    })
}
