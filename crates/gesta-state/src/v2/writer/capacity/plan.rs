use super::*;
use crate::v2::objects::Objects;
use std::collections::{BTreeMap, BTreeSet};

// Object admission already verified page shape, ordered disjoint child ranges,
// depth, intent slots and lengths. Read only the fields needed across pages.
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Page {
    Branch { children: Vec<Child> },
    Leaf { entries: Vec<Entry> },
}

#[derive(Deserialize)]
struct Child {
    page: String,
}

#[derive(Deserialize)]
struct Entry {
    key: String,
    value: Dispatch,
}

#[derive(Deserialize)]
struct Dispatch {
    resource: String,
    instance: String,
    requires: Option<String>,
    action: String,
    intent: Intent,
}

#[derive(Deserialize)]
struct Intent {
    version: String,
}

pub(super) fn count(
    sql: &impl Sql,
    stage: &str,
    operation: &str,
    root: Option<&str>,
) -> Result<u64> {
    use crate::sql::Value;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_dispatches(
        operation TEXT NOT NULL,dispatch TEXT NOT NULL,resource TEXT NOT NULL,instance TEXT NOT NULL,
        action TEXT NOT NULL,requires_id TEXT,intent TEXT NOT NULL,PRIMARY KEY(operation,dispatch))",&[])?;
    sql.exec("CREATE INDEX IF NOT EXISTS v2_dispatch_resource ON v2_dispatches(operation,resource,instance)",&[])?;
    resolution::project(sql)?;
    let Some(root) = root else { return Ok(0) };
    let objects = Objects::open(sql, stage)?;
    let uploaded = |kind: &str, id: &str| -> Result<()> {
        if !operation::uploaded(sql, stage, operation, kind, id)? {
            return Err(conflict("missing_object"));
        }
        Ok(())
    };
    let mut pages = vec![root.to_owned()];
    let mut total = 1;
    let mut dispatches = BTreeMap::new();
    while let Some(id) = pages.pop() {
        uploaded("plan", &id)?;
        let bytes = objects.get("plan", &id)?;
        match serde_json::from_slice(&bytes).map_err(|_| conflict("invalid_plan"))? {
            Page::Branch { children } => {
                total += children.len();
                if total > 4096 {
                    return Err(refuse(413, "too_large"));
                }
                pages.extend(children.into_iter().map(|child| child.page));
            }
            Page::Leaf { entries } => {
                for entry in entries {
                    uploaded("approved_intent", &entry.value.intent.version)?;
                    dispatches.insert(entry.key, entry.value);
                }
            }
        }
    }
    let count = check(&dispatches)?;
    for (dispatch, entry) in dispatches {
        sql.exec("INSERT INTO v2_dispatches(operation,dispatch,resource,instance,action,requires_id,intent)
            VALUES (?1,?2,?3,?4,?5,?6,?7)",&[
                Value::text(operation),Value::Text(dispatch),Value::Text(entry.resource),Value::Text(entry.instance),
                Value::Text(entry.action),entry.requires.map_or(Value::Null,Value::Text),Value::Text(entry.intent.version)
            ])?;
    }
    Ok(count)
}

fn check(dispatches: &BTreeMap<String, Dispatch>) -> Result<u64> {
    let invalid = || conflict("invalid_plan");
    let mut resources = BTreeSet::new();
    let mut replacements = BTreeSet::new();
    let mut visited = BTreeMap::new();
    for (start, dispatch) in dispatches {
        resources.insert(&dispatch.resource);
        if dispatch.action == "create_replacement" {
            let key = dispatch.requires.as_ref().ok_or_else(invalid)?;
            let prior = dispatches.get(key).ok_or_else(invalid)?;
            if prior.action != "replace_delete_first"
                || prior.resource != dispatch.resource
                || prior.instance == dispatch.instance
                || !replacements.insert(key)
            {
                return Err(invalid());
            }
        }
        // Each dispatch has at most one prerequisite. Re-entering this walk
        // is a cycle; meeting an earlier walk ends a valid chain.
        let mut key = start;
        loop {
            if let Some(previous) = visited.insert(key, start) {
                if previous == start {
                    return Err(invalid());
                }
                break;
            }
            let next = dispatches.get(key).ok_or_else(invalid)?;
            let Some(required) = &next.requires else { break };
            key = required;
        }
    }
    if dispatches
        .iter()
        .any(|(key, d)| d.action == "replace_delete_first" && !replacements.contains(key))
    {
        return Err(invalid());
    }
    Ok(resources.len() as u64)
}
