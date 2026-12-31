//! The public cursor counts sorted inventory ids. The independent typed walk, not that
//! count, proves which pages and versions belong to the candidate.

mod walk;

use super::*;
use crate::sql::Value;
use crate::v2::objects::{Objects, digest};
use checkpoint::id as hash;
use serde_json::Value as Json;

fn corrupt() -> SqlError {
    SqlError("invalid verification progress".into())
}

fn mismatch() -> Failure {
    conflict("inventory_mismatch")
}

fn text<'a>(object: &'a Json, key: &str) -> Result<&'a str> {
    object.get(key).and_then(Json::as_str).ok_or_else(bad_request)
}

fn schema(sql: &impl Sql) -> Result<()> {
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_verification (
            operation TEXT PRIMARY KEY, state BLOB NOT NULL, checksum TEXT NOT NULL)",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_verify_index (
            operation TEXT NOT NULL,id TEXT NOT NULL,body BLOB NOT NULL,
            PRIMARY KEY(operation,id))",
        &[],
    )?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct State {
    operation: String,
    manifest: String,
    checkpoint: String,
    inventory: String,
    // None replaces the entire cursor at completion.
    cursor: Option<Cursor>,
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    version: u64,
    offset: u64,
    frontier: Option<String>,
    visited: Option<String>,
    walk: walk::Walk,
}

impl State {
    fn reply(&self) -> Json {
        match &self.cursor {
            None => json!({"operation":self.operation,"manifest":self.manifest,
                "inventory":self.inventory,"checkpoint":self.checkpoint,"phase":"verified"}),
            Some(c) => json!({"operation":self.operation,"manifest":self.manifest,
                "inventory":self.inventory,"phase":if c.version == 0 || c.walk.next.is_some() {
                    "inventory"
                } else { "walk" },"version":c.version,"offset":c.offset,
                "frontier":c.frontier,"visited":c.visited}),
        }
    }

    fn save(&self, sql: &impl Sql, previous: Option<String>) -> Result<()> {
        let bytes = serde_json::to_vec(self).map_err(|_| corrupt())?;
        let checksum = digest(&bytes);
        let params = [Value::text(&self.operation), Value::Blob(bytes), Value::Text(checksum)];
        match previous {
            None => sql.exec(
                "INSERT INTO v2_verification(operation,state,checksum) VALUES (?1,?2,?3)",
                &params,
            )?,
            Some(old) => {
                let [op, body, id] = params;
                if sql
                    .query(
                        "UPDATE v2_verification SET state=?2,checksum=?3
                     WHERE operation=?1 AND checksum=?4 RETURNING 1",
                        &[op, body, id, Value::Text(old)],
                    )?
                    .is_empty()
                {
                    return Err(corrupt().into());
                }
            }
        }
        Ok(())
    }

    fn check(&self, checkpoint: &Json, manifest: &Json) -> Result<()> {
        if self.manifest != hash(manifest)?
            || self.checkpoint != hash(checkpoint)?
            || manifest.get("operation").and_then(Json::as_str) != Some(&self.operation)
            || manifest.get("inventory").and_then(Json::as_str) != Some(&self.inventory)
            || manifest.get("checkpoint").and_then(Json::as_str) != Some(&self.checkpoint)
        {
            return Err(corrupt().into());
        }
        Ok(())
    }
}

fn load(sql: &impl Sql, op: &str) -> Result<Option<(State, String)>> {
    schema(sql)?;
    let rows = sql.query(
        "SELECT state,checksum FROM v2_verification WHERE operation=?1",
        &[Value::text(op)],
    )?;
    let Some(row) = rows.first() else { return Ok(None) };
    let [Value::Blob(bytes), Value::Text(id)] = row.as_slice() else {
        return Err(corrupt().into());
    };
    let state: State = serde_json::from_slice(bytes).map_err(|_| corrupt())?;
    if digest(bytes) != *id || state.operation != op {
        return Err(corrupt().into());
    }
    if let Some(cursor) = &state.cursor {
        if cursor.offset > cursor.walk.listed || cursor.version > MAX {
            return Err(corrupt().into());
        }
        for root in [&cursor.frontier, &cursor.visited].into_iter().flatten() {
            let pages = sql.query(
                "SELECT body FROM v2_verify_index WHERE operation=?1 AND id=?2",
                &[Value::text(op), Value::text(root)],
            )?;
            if !matches!(pages.first().and_then(|r| r.first()), Some(Value::Blob(b)) if digest(b) == *root)
            {
                return Err(corrupt().into());
            }
        }
    }
    Ok(Some((state, id.clone())))
}

fn pin(sql: &impl Sql, op: &str, page: Json) -> Result<String> {
    let bytes = serde_json::to_vec(&page).map_err(|_| corrupt())?;
    if bytes.len() > 65_536 {
        return Err(corrupt().into());
    }
    let id = digest(&bytes);
    sql.exec(
        "INSERT OR IGNORE INTO v2_verify_index(operation,id,body) VALUES (?1,?2,?3)",
        &[Value::text(op), Value::text(&id), Value::Blob(bytes)],
    )?;
    Ok(id)
}

// A large range is a slice of the immutable inventory chain. Never rebuild a growing
// visited tree or materialize the unconsumed suffix on every verify request.
fn index(
    sql: &impl Sql,
    state: &State,
    start: u64,
    end: u64,
    visited: bool,
) -> Result<Option<String>> {
    if start == end {
        return Ok(None);
    }
    let page = if end - start > 256 {
        json!({"end":end,"inventory":state.inventory,"kind":"range","start":start,"visited":visited})
    } else {
        let rows = sql.query(
            "SELECT id FROM v2_verify_pages WHERE operation=?1 AND position>=?2 AND position<?3
             ORDER BY position LIMIT 256",
            &[Value::text(&state.operation), Value::int(start), Value::int(end)],
        )?;
        if rows.len() as u64 != end - start {
            return Err(corrupt().into());
        }
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let id = row.first().and_then(Value::as_str).ok_or_else(corrupt)?;
            entries.push(if visited {
                json!({"key":id,"value":true})
            } else {
                json!({"key":id,"value":{"depth":1,"page":id}})
            });
        }
        json!({"entries":entries,"kind":"leaf"})
    };
    Ok(Some(pin(sql, &state.operation, page)?))
}

pub(super) fn begin(
    sql: &impl Sql,
    grant: &Grant,
    manifest: &Json,
    checkpoint: &Json,
) -> Result<Json> {
    let op = text(manifest, "operation")?;
    let id = hash(manifest)?;
    if let Some((state, _)) = load(sql, op)? {
        if state.manifest != id {
            return Err(conflict("request_conflict"));
        }
        state.check(checkpoint, manifest)?;
        return Ok(state.reply());
    }
    let stage = &grant.fence.stage;
    let inventory = text(manifest, "inventory")?;
    let key = if let Some(affected) = checkpoint.get("affected").and_then(Json::as_str) {
        sql.query(
            "SELECT first_key FROM v2_objects WHERE stage=?1 AND kind='affected' AND id=?2",
            &[Value::text(stage), Value::text(affected)],
        )?
        .pop()
        .and_then(|mut r| r.pop())
        .and_then(Value::into_text)
        .ok_or_else(|| conflict("missing_object"))?
    } else {
        op.to_owned()
    };
    let checkpoint_id = hash(checkpoint)?;
    if text(manifest, "checkpoint")? != checkpoint_id {
        return Err(conflict("incomplete"));
    }
    let walk = walk::begin(sql, stage, op, manifest, checkpoint)?;
    let frontier = pin(
        sql,
        op,
        json!({"entries":[{"key":key,"value":{"depth":0,"page":inventory}}],"kind":"leaf"}),
    )?;
    let state = State {
        operation: op.into(),
        manifest: id,
        checkpoint: checkpoint_id,
        inventory: inventory.into(),
        cursor: Some(Cursor {
            version: 0,
            offset: 0,
            frontier: Some(frontier),
            visited: None,
            walk,
        }),
    };
    state.save(sql, None)?;
    Ok(state.reply())
}

pub(super) fn advance(sql: &impl Sql, grant: &Grant, body: &Json) -> Result<Response> {
    if body.as_object().ok_or_else(bad_request)?.keys().any(|key| {
        !matches!(key.as_str(), "operation" | "grant" | "manifest" | "expected_version" | "limit")
    }) {
        return Err(refuse(400, "unknown_field"));
    }
    let op = text(body, "operation")?;
    let id = text(body, "manifest")?;
    let expected = body.get("expected_version").and_then(Json::as_u64).ok_or_else(bad_request)?;
    let limit = body
        .get("limit")
        .and_then(Json::as_u64)
        .filter(|n| (1..=4).contains(n))
        .ok_or_else(bad_request)?;
    let (mut state, checksum) = load(sql, op)?.ok_or_else(|| conflict("stale_cursor"))?;
    let mut cursor = state.cursor.take().ok_or_else(|| conflict("completed"))?;
    if expected != cursor.version || id != state.manifest {
        return Err(conflict("stale_cursor"));
    }
    let header = operation::load(sql, grant, op)?;
    if header.get("phase").and_then(Json::as_str) != Some("preparing") {
        return Err(conflict("invalid_phase"));
    }
    if header.get("checkpoint").and_then(Json::as_str) != Some(&state.checkpoint) {
        return Err(corrupt().into());
    }
    let (checkpoint, manifest) = checkpoint::load(sql, op)?;
    state.check(&checkpoint, &manifest)?;
    let version = next(cursor.version)?;
    let done = cursor.walk.step(sql, &grant.fence.stage, op, &checkpoint, &manifest, limit)?;
    if cursor.walk.next.is_none() {
        cursor.offset = (cursor.offset + limit).min(cursor.walk.listed);
    }
    if !done || cursor.offset < cursor.walk.listed {
        cursor.version = version;
        cursor.visited = index(sql, &state, 0, cursor.offset, true)?;
        cursor.frontier = if let Some(next) = &cursor.walk.next {
            Some(pin(
                sql,
                op,
                json!({"entries":[{"key":next,"value":{"depth":0,"page":next}}],"kind":"leaf"}),
            )?)
        } else {
            index(sql, &state, cursor.offset, cursor.walk.listed, false)?
        };
        state.cursor = Some(cursor);
    }
    state.save(sql, Some(checksum))?;
    Ok(Response::json(200, &state.reply()))
}

pub(super) fn progress(sql: &impl Sql, op: &str) -> Result<Json> {
    let (state, _) = load(sql, op)?.ok_or_else(|| conflict("incomplete"))?;
    if state.cursor.is_none() {
        proven(sql, op, &state.manifest)?;
    } else {
        let (checkpoint, manifest) = checkpoint::load(sql, op)?;
        state.check(&checkpoint, &manifest)?;
    }
    Ok(state.reply())
}

pub(super) fn proven(sql: &impl Sql, op: &str, manifest: &str) -> Result<()> {
    let (state, _) = load(sql, op)?.ok_or_else(|| conflict("incomplete"))?;
    if state.cursor.is_some() || state.manifest != manifest {
        return Err(conflict("incomplete"));
    }
    let (checkpoint, prepared) = checkpoint::load(sql, op)?;
    state.check(&checkpoint, &prepared)
}
