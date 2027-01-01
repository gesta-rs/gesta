//! Incoming counts include queued edges until the transaction applying their ticket.
//! Each admission owns a distinct set of edge rows, even when the same bytes are
//! admitted again while an earlier incarnation is being collected.
use super::Objects;
use crate::sql::{Sql, SqlError, Value};
use serde_json::Value as Json;

type Result<T, E = SqlError> = std::result::Result<T, E>;
fn corrupt() -> SqlError {
    SqlError("invalid immutable reference".into())
}

// Each stage has its own database. Count the bytes once per admission, not
// per reference. The fixed charge covers keys, framing and queue indexes.
// Only immutable columns affect cost, so moving an edge to the queue is free
// and only deleting it (not deleting its parent) refunds its charge.
pub(crate) fn meter(sql: &impl Sql, table: &str) -> Result<()> {
    for (action, row, sign) in [("INSERT", "NEW", "+"), ("DELETE", "OLD", "-")] {
        let bytes = match (table, row) {
            ("v2_objects", "NEW") => "512+NEW.size",
            ("v2_objects", _) => "512+OLD.size",
            ("v2_object_paths", "NEW") => "512+coalesce(length(NEW.entry),0)",
            ("v2_object_paths", _) => "512+coalesce(length(OLD.entry),0)",
            _ => "512",
        };
        sql.exec(
            &format!(
                "CREATE TRIGGER IF NOT EXISTS {table}_meter_{action} AFTER {action} ON {table}
                 BEGIN UPDATE v2_retained_usage SET used=used{sign}({bytes}) WHERE singleton=1; END"
            ),
            &[],
        )?;
    }
    Ok(())
}

pub(crate) fn schema(sql: &impl Sql) -> Result<()> {
    if !sql.query("SELECT 1 FROM sqlite_master WHERE name='v2_retained_usage'", &[])?.is_empty() {
        return Ok(());
    }
    super::storage::schema(sql)?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_incoming(stage TEXT NOT NULL,kind TEXT NOT NULL,id TEXT NOT NULL,
        refs INTEGER NOT NULL DEFAULT 0 CHECK(refs BETWEEN 0 AND 9007199254740991),PRIMARY KEY(stage,kind,id))",&[])?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_edges(seq INTEGER PRIMARY KEY AUTOINCREMENT,stage TEXT NOT NULL,
        kind TEXT NOT NULL,parent TEXT NOT NULL,role TEXT NOT NULL,child TEXT NOT NULL,queued INTEGER NOT NULL DEFAULT 0)",&[])?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_parent_edges ON v2_edges(stage,kind,parent) WHERE queued=0",
        &[],
    )?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_edge_queue ON v2_edges(stage,seq) WHERE queued=1",
        &[],
    )?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_roots(stage TEXT NOT NULL,source TEXT NOT NULL,owner TEXT NOT NULL,
        kind TEXT NOT NULL,id TEXT NOT NULL,expires INTEGER,PRIMARY KEY(stage,source,owner,kind,id))",&[])?;
    sql.exec("CREATE INDEX IF NOT EXISTS v2_root_expiry ON v2_roots(stage,expires) WHERE expires IS NOT NULL",&[])?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_edge_ticket(stage TEXT PRIMARY KEY,seq INTEGER NOT NULL,
        ticket TEXT NOT NULL,parent TEXT NOT NULL,role TEXT NOT NULL,child TEXT NOT NULL,remaining INTEGER)",&[])?;
    sql.exec(
        "CREATE TABLE v2_retained_usage(singleton INTEGER PRIMARY KEY CHECK(singleton=1),
         used INTEGER NOT NULL CHECK(used BETWEEN 0 AND 9007199254740991))",
        &[],
    )?;
    // Never initialize an unmetered, populated store at zero. A missing
    // counter blocks new debits without preventing recovery or deletions.
    sql.exec(
        "INSERT INTO v2_retained_usage SELECT 1,0
         WHERE NOT EXISTS(SELECT 1 FROM v2_objects)
           AND NOT EXISTS(SELECT 1 FROM v2_edges)
           AND NOT EXISTS(SELECT 1 FROM v2_roots)
           AND NOT EXISTS(SELECT 1 FROM v2_edge_ticket)
           AND NOT EXISTS(SELECT 1 FROM sqlite_master WHERE name='v2_retired_work')",
        &[],
    )?;
    for table in ["v2_objects", "v2_object_paths", "v2_edges", "v2_roots", "v2_edge_ticket"] {
        meter(sql, table)?;
    }
    Ok(())
}

fn add(sql: &impl Sql, key: &[Value]) -> Result<()> {
    if sql
        .query(
            "UPDATE v2_incoming SET refs=refs+1 WHERE stage=?1 AND kind=?2 AND id=?3 RETURNING 1",
            key,
        )?
        .is_empty()
    {
        return Err(corrupt());
    }
    Ok(())
}

impl<S: Sql> Objects<'_, S> {
    pub(super) fn link(&self, kind: &str, id: &str, object: Option<&Json>) -> Result<()> {
        let key = [Value::text(self.stage), Value::text(kind), Value::text(id)];
        self.sql.exec("INSERT INTO v2_incoming(stage,kind,id) VALUES(?1,?2,?3)", &key)?;
        let Some(page) = object else { return Ok(()) };
        let [stage, parent_kind, parent] = key;
        let mut args = [stage, Value::Null, Value::Null, parent_kind, parent];
        let mut edge = |role: &str, child: &Json| -> Result<()> {
            args[1] = Value::text(role);
            args[2] = Value::text(child.as_str().ok_or_else(corrupt)?);
            add(self.sql, &args[..3])?;
            self.sql.exec(
                "INSERT INTO v2_edges(stage,kind,parent,role,child) VALUES(?1,?4,?5,?2,?3)",
                &args,
            )
        };
        if kind == "head" {
            for name in ["resources", "ownership", "evidence", "availability"] {
                let root =
                    page.get("roots").and_then(|roots| roots.get(name)).ok_or_else(corrupt)?;
                if !root.is_null() {
                    edge(if name == "evidence" { "evidence_index" } else { name }, root)?;
                }
            }
        } else if kind == "inventory" {
            // An inventory is a list of untyped verification hints. Only the
            // linked suffix is a typed reference; uploads have their own roots.
            if !page["next"].is_null() {
                edge(kind, &page["next"])?;
            }
        } else if let Some(children) = page["children"].as_array() {
            for child in children {
                edge(kind, &child["page"])?;
            }
        } else if matches!(kind, "resources" | "evidence_index" | "plan") {
            for entry in page["entries"].as_array().ok_or_else(corrupt)? {
                let slot = &entry["value"];
                match kind {
                    "plan" => edge(
                        "approved_intent",
                        slot.pointer("/intent/version").ok_or_else(corrupt)?,
                    )?,
                    "resources" => edge("resource", &slot["version"])?,
                    _ => edge("evidence", &slot["version"])?,
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn hold(
    sql: &impl Sql,
    stage: &str,
    source: &str,
    owner: &str,
    kind: &str,
    id: &str,
    expires: Option<u64>,
) -> Result<()> {
    let key = [
        Value::text(stage),
        Value::text(kind),
        Value::text(id),
        Value::text(source),
        Value::text(owner),
        expires.map_or(Value::Null, Value::int),
    ];
    if !sql
        .query(
            "INSERT INTO v2_roots(stage,kind,id,source,owner,expires) VALUES(?1,?2,?3,?4,?5,?6)
        ON CONFLICT DO NOTHING RETURNING 1",
            &key,
        )?
        .is_empty()
    {
        add(sql, &key[..3])?;
    } else if expires.is_some() {
        sql.exec("UPDATE v2_roots SET expires=?6 WHERE stage=?1 AND source=?4 AND owner=?5 AND kind=?2 AND id=?3 AND expires<?6",&key)?;
    }
    Ok(())
}

pub(crate) fn release(
    sql: &impl Sql,
    stage: &str,
    source: &str,
    owner: &str,
    kind: &str,
    id: &str,
) -> Result<()> {
    let key = [
        Value::text(stage),
        Value::text(kind),
        Value::text(id),
        Value::text(source),
        Value::text(owner),
    ];
    if !sql.query("DELETE FROM v2_roots WHERE stage=?1 AND source=?4 AND owner=?5 AND kind=?2 AND id=?3 RETURNING 1",&key)?.is_empty(){
        decrement(sql,&key[..3])?;
    }
    Ok(())
}

// A page has at most 256 entries; an immutable payload at most four chunks.
// Never descend into a child while deleting the parent.
pub(crate) fn decrement(sql: &impl Sql, key: &[Value]) -> Result<u64> {
    let rows=sql.query("UPDATE v2_incoming SET refs=refs-1 WHERE stage=?1 AND kind=?2 AND id=?3 AND refs>0 RETURNING refs",key)?;
    let refs = rows.first().and_then(|r| r.first()).and_then(Value::as_u64).ok_or_else(corrupt)?;
    if refs == 0 {
        sql.exec(
            "UPDATE v2_edges SET queued=1 WHERE stage=?1 AND kind=?2 AND parent=?3 AND queued=0",
            key,
        )?;
        sql.exec("DELETE FROM v2_object_paths WHERE stage=?1 AND kind=?2 AND page=?3", key)?;
        sql.exec("DELETE FROM v2_object_chunks WHERE stage=?1 AND kind=?2 AND id=?3", key)?;
        if sql
            .query("DELETE FROM v2_objects WHERE stage=?1 AND kind=?2 AND id=?3 RETURNING 1", key)?
            .is_empty()
        {
            return Err(corrupt());
        }
        sql.exec("DELETE FROM v2_incoming WHERE stage=?1 AND kind=?2 AND id=?3", key)?;
    }
    Ok(refs)
}
