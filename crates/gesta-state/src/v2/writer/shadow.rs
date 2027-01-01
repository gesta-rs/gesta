//! Registry-only delta transfer. The closed gate sequence is the generation number.
//! A lookup seeks the newest change at or below the visible sequence, so publication
//! neither copies unchanged owners nor rewrites the staged rows. A null claim is a
//! tombstone, not permission to reuse a logical id.
mod pages;
#[cfg(test)]
mod tests;

use super::*;
use crate::sql::Value;
use crate::v2::objects::digest;
use serde_json::Value as Json;
use storage::{decode, encode};

fn corrupt() -> SqlError {
    SqlError("invalid ownership transfer".into())
}

pub(super) fn schema(sql: &impl Sql) -> Result<()> {
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_owner_heads(
            stage TEXT PRIMARY KEY NOT NULL, generation INTEGER NOT NULL)",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_owner_changes(
            stage TEXT NOT NULL, resource TEXT NOT NULL, generation INTEGER NOT NULL,
            claim BLOB NOT NULL, disposition BLOB NOT NULL,
            PRIMARY KEY(stage,resource,generation))",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_owner_transfers(
            stage TEXT NOT NULL, operation TEXT NOT NULL, state BLOB NOT NULL, cache BLOB,
            published INTEGER NOT NULL, PRIMARY KEY(stage,operation))",
        &[],
    )?;
    sql.exec(
        "CREATE UNIQUE INDEX IF NOT EXISTS v2_one_shadow ON v2_owner_transfers(stage)
         WHERE published=0",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_owner_frontier(
            stage TEXT NOT NULL, operation TEXT NOT NULL, first_key TEXT NOT NULL,
            upper_key TEXT NOT NULL, page TEXT NOT NULL, depth INTEGER NOT NULL,
            PRIMARY KEY(stage,operation,first_key))",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_owner_replies(
            stage TEXT NOT NULL, operation TEXT NOT NULL, step TEXT NOT NULL,
            request TEXT NOT NULL, reply BLOB NOT NULL, PRIMARY KEY(stage,operation,step))",
        &[],
    )?;
    Ok(())
}

pub(super) fn visible_change(sql: &impl Sql, stage: &str, resource: &str) -> Result<Option<Json>> {
    let rows = sql.query(
        "SELECT claim FROM v2_owner_changes WHERE stage=?1 AND resource=?2
         AND generation <= (SELECT generation FROM v2_owner_heads WHERE stage=?1)
         ORDER BY generation DESC LIMIT 1",
        &[Value::text(stage), Value::text(resource)],
    )?;
    rows.first().and_then(|row| row.first()).map(decode).transpose()
}

pub(super) fn current_owner(sql: &impl Sql, stage: &str, resource: &str) -> Result<Option<Json>> {
    schema(sql)?;
    Ok(visible_change(sql, stage, resource)?.filter(|claim| !claim.is_null()))
}

#[derive(Serialize, Deserialize)]
struct Budget {
    cache: u64,
    shadow: u64,
    frontier: u64,
    receipts: u64,
}

impl Budget {
    fn load(sql: &impl Sql, grant: &Grant, operation: &str) -> Result<Self> {
        let rows = sql.query(
            "SELECT quote FROM v2_capacity WHERE store=?1 AND stage=?2 AND operation=?3
             AND summary IS NOT NULL",
            &[
                Value::text(&grant.fence.store),
                Value::text(&grant.fence.stage),
                Value::text(operation),
            ],
        )?;
        let quote: Json = decode(
            rows.first().and_then(|r| r.first()).ok_or_else(|| conflict("missing_charge"))?,
        )?;
        Self::deserialize(quote.pointer("/bounds/index").ok_or_else(corrupt)?)
            .map_err(|_| corrupt().into())
    }
}

fn charge(balance: &mut u64, amount: u64) -> Result<()> {
    *balance = balance.checked_sub(amount).ok_or_else(|| conflict("underquoted"))?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct Transfer {
    stage: String,
    operation: String,
    manifest: String,
    root: String,
    generation: u64,
    installation: Json,
    expanded_root: bool,
    next_batch: u64,
    leaf_index: u64,
    offset: usize,
    pending: u64,
    budget: Budget,
    receipt: Option<Json>,
}

fn key(stage: &str, operation: &str) -> [Value; 2] {
    [Value::text(stage), Value::text(operation)]
}

fn load(sql: &impl Sql, stage: &str, operation: &str) -> Result<Option<Transfer>> {
    let rows = sql.query(
        "SELECT state FROM v2_owner_transfers WHERE stage=?1 AND operation=?2",
        &key(stage, operation),
    )?;
    rows.first().and_then(|row| row.first()).map(decode).transpose()
}

impl Transfer {
    fn key(&self) -> [Value; 2] {
        key(&self.stage, &self.operation)
    }

    fn progress(&self) -> Json {
        json!({"operation":self.operation,"manifest":self.manifest,"root":self.root,
            "next_batch":self.next_batch,"leaf_index":self.leaf_index,"offset":self.offset,
            "complete":self.pending == 0,"visible":self.receipt.is_some()})
    }

    fn save(&self, sql: &impl Sql) -> Result<()> {
        let [stage, op] = self.key();
        sql.exec(
            "UPDATE v2_owner_transfers SET state=?3,published=?4 WHERE stage=?1 AND operation=?2",
            &[stage, op, encode(self)?, Value::int(u64::from(self.receipt.is_some()))],
        )?;
        Ok(())
    }

    fn publish(&mut self, sql: &impl Sql, body: &Json) -> Result<Json> {
        if number(body, "expected_batches")? != self.next_batch
            || self.next_batch == 0
            || self.pending != 0
            || self.offset != 0
        {
            return Err(conflict("incomplete"));
        }
        if let Some(receipt) = &self.receipt {
            return Ok(receipt.clone());
        }
        if !sql
            .query(
                "SELECT 1 FROM v2_owner_frontier WHERE stage=?1 AND operation=?2
             UNION ALL SELECT 1 FROM v2_owner_transfers WHERE stage=?1 AND operation=?2
             AND cache IS NOT NULL LIMIT 1",
                &self.key(),
            )?
            .is_empty()
        {
            return Err(conflict("incomplete"));
        }
        let receipt = json!({"stage":self.stage,"operation":self.operation,"manifest":self.manifest,
            "participant":"registry","revision":number(&self.installation,"revision")?,"installed":self.root});
        sql.exec(
            "INSERT INTO v2_owner_heads(stage,generation) VALUES(?1,?2)
             ON CONFLICT(stage) DO UPDATE SET generation=excluded.generation",
            &[Value::text(&self.stage), Value::int(self.generation)],
        )?;
        self.receipt = Some(receipt.clone());
        self.save(sql)?;
        Ok(receipt)
    }
}

pub(super) fn cursor(sql: &impl Sql, stage: &str, operation: &str) -> Result<Option<Json>> {
    schema(sql)?;
    let Some(state) = load(sql, stage, operation)? else { return Ok(None) };
    let page = if state.pending == 0 { None } else { Some(state.first(sql)?.id) };
    let mut reply = state.progress();
    let fields = reply.as_object_mut().ok_or_else(corrupt)?;
    fields.insert("page".into(), json!(page));
    fields.insert("ownership_epoch".into(), json!(number(&state.installation, "ownership_epoch")?));
    fields.insert(
        "receipt".into(),
        match state.receipt {
            Some(receipt) => receipt,
            None => Json::Null,
        },
    );
    Ok(Some(reply))
}

fn text<'a>(value: &'a Json, field: &str) -> Result<&'a str> {
    value.get(field).and_then(Json::as_str).ok_or_else(bad_request)
}

fn number(value: &Json, field: &str) -> Result<u64> {
    value.get(field).and_then(Json::as_u64).filter(|n| *n <= MAX).ok_or_else(bad_request)
}

fn bytes(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| bad_request())
}

fn begin(
    sql: &impl Sql,
    grant: &Grant,
    manifest: &Json,
    manifest_id: String,
    body: &Json,
    existing: Option<Transfer>,
) -> Result<Json> {
    let ack = body.get("ack").ok_or_else(bad_request)?;
    let page = body.get("root_page").ok_or_else(bad_request)?;
    let stage = &grant.fence.stage;
    let operation = text(manifest, "operation")?;
    let root = text(manifest, "delta_root")?;
    let generation = number(ack, "gate_sequence")?;
    if body.get("manifest") != Some(manifest)
        || text(ack, "manifest")? != manifest_id
        || text(ack, "stage")? != stage
        || text(ack, "operation")? != operation
        || text(ack, "participant")? != "stage"
        || text(ack, "installed")? != text(manifest, "candidate_head")?
        || number(ack, "revision")? != number(manifest, "revision")?
        || generation == 0
        || number(ack, "ownership_epoch")? < number(manifest, "ownership_epoch")?
    {
        return Err(conflict("decision_mismatch"));
    }
    let root_page = pages::Page::root(root)?;
    let children = if page.is_null() {
        None
    } else {
        let canonical = bytes(page)?;
        if digest(&canonical) != root {
            return Err(conflict("wrong_page"));
        }
        Some(root_page.children(page, canonical.len())?)
    };
    if let Some(mut state) = existing {
        if state.installation != *ack || state.expanded_root != children.is_some() {
            return Err(conflict("ack_mismatch"));
        }
        // Return the original begin response, not the later recovery cursor.
        state.next_batch = 0;
        state.leaf_index = 0;
        state.offset = 0;
        state.pending = 1;
        state.receipt = None;
        return Ok(state.progress());
    }
    if !sql
        .query(
            "SELECT 1 FROM v2_owner_transfers WHERE stage=?1 AND published=0
         UNION ALL SELECT 1 FROM v2_owner_heads WHERE stage=?1 AND generation>=?2 LIMIT 1",
            &[Value::text(stage), Value::int(generation)],
        )?
        .is_empty()
    {
        return Err(conflict("superseded_operation"));
    }
    let mut state = Transfer {
        stage: stage.clone(),
        operation: operation.into(),
        manifest: manifest_id,
        root: root.into(),
        generation,
        installation: ack.clone(),
        expanded_root: children.is_some(),
        next_batch: 0,
        leaf_index: 0,
        offset: 0,
        pending: 0,
        budget: Budget::load(sql, grant, operation)?,
        receipt: None,
    };
    let pages = match children.as_deref() {
        Some(pages) => pages,
        None => std::slice::from_ref(&root_page),
    };
    state.reserve_pages(pages)?;
    sql.exec(
        "INSERT INTO v2_owner_transfers(stage,operation,state,published) VALUES(?1,?2,?3,0)",
        &[Value::text(stage), Value::text(operation), encode(&state)?],
    )?;
    state.push(sql, pages)?;
    Ok(state.progress())
}

/// The caller checks the active decision, stage acknowledgement and closed gate in
/// this transaction. Recovery grants change transport authority, never batch identity.
pub(super) fn apply(
    sql: &impl Sql,
    grant: &Grant,
    operation: &str,
    manifest: &Json,
    step: &str,
    body: &Json,
) -> Result<Json> {
    let count = match step {
        "begin_ownership" | "expand_owners" | "publish_owners" => 4,
        "stage_owners" => 9,
        _ => return Err(bad_request()),
    };
    if body.as_object().map(|m| m.len()) != Some(count) || body.get("grant") != Some(&json!(grant))
    {
        return Err(bad_request());
    }
    if bytes(body)?.len() > 69_632 {
        return Err(conflict("limit"));
    }
    let stage = &grant.fence.stage;
    if text(manifest, "stage")? != stage || text(manifest, "operation")? != operation {
        return Err(conflict("decision_mismatch"));
    }
    let id = digest(&bytes(manifest)?);
    schema(sql)?;
    let existing = load(sql, stage, operation)?;
    if let Some(state) = &existing
        && state.receipt.is_some()
        && !sql
            .query(
                "SELECT 1 FROM v2_owner_heads WHERE stage=?1 AND generation>?2
             UNION ALL SELECT 1 FROM v2_owner_transfers WHERE stage=?1 AND published=0 LIMIT 1",
                &[Value::text(stage), Value::int(state.generation)],
            )?
            .is_empty()
    {
        return Err(conflict("superseded_operation"));
    }
    if step == "begin_ownership" {
        return begin(sql, grant, manifest, id, body, existing);
    }
    let mut state = existing.ok_or_else(|| conflict("superseded_operation"))?;
    if text(body, "operation")? != operation || id != state.manifest {
        return Err(conflict("superseded_operation"));
    }
    if step == "expand_owners" {
        if text(body, "root")? != state.root {
            return Err(conflict("wrong_page"));
        }
        return state.expand(sql, body.get("page").ok_or_else(bad_request)?);
    }
    if text(body, "manifest")? != state.manifest {
        return Err(conflict("decision_mismatch"));
    }
    if step == "stage_owners" { state.batch(sql, body) } else { state.publish(sql, body) }
}
