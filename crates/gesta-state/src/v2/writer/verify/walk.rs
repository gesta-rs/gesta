//! Visit higher pages first. By the time a child can be dequeued, both trees have
//! exposed its incoming edges. Equal typed edges cancel without reading their subtree.

use super::*;
use std::collections::BTreeMap;

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Walk {
    pub(super) next: Option<String>,
    pub(super) listed: u64,
    reached: u64,
    unmatched_versions: u64,
    pending: u64,
    updates: Option<Updates>,
    candidate_epoch: u64,
    created: bool,
    deleted: bool,
}

fn schema(sql: &impl Sql) -> Result<()> {
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_verify_pages (
            operation TEXT NOT NULL,position INTEGER NOT NULL,id TEXT NOT NULL,
            PRIMARY KEY(operation,position),UNIQUE(operation,id))",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_verify_versions (
            operation TEXT NOT NULL,id TEXT NOT NULL,flags INTEGER NOT NULL,
            PRIMARY KEY(operation,id))",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_verify_queue (
            operation TEXT NOT NULL,kind TEXT NOT NULL,id TEXT NOT NULL,
            prior INTEGER NOT NULL,height INTEGER NOT NULL,first_key TEXT NOT NULL,
            PRIMARY KEY(operation,kind,id))",
        &[],
    )?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_verify_order
         ON v2_verify_queue(operation,height DESC,kind,id)",
        &[],
    )?;
    Ok(())
}

struct Store<'a, S> {
    sql: &'a S,
    stage: &'a str,
    op: &'a str,
    affected: &'a Json,
    objects: Objects<'a, S>,
}

impl<'a, S: Sql> Store<'a, S> {
    fn open(sql: &'a S, stage: &'a str, op: &'a str, affected: &'a Json) -> Result<Self> {
        Ok(Self { sql, stage, op, affected, objects: Objects::open(sql, stage)? })
    }

    fn uploaded(&self, kind: &str, id: &str) -> Result<()> {
        if !operation::uploaded(self.sql, self.stage, self.op, kind, id)? {
            return Err(conflict("missing_object"));
        }
        Ok(())
    }

    fn read(&self, kind: &str, id: &str, prior: bool) -> Result<Json> {
        if !prior {
            self.uploaded(kind, id)?;
        }
        let bytes = self.objects.get(kind, id)?;
        Ok(serde_json::from_slice(&bytes).map_err(|_| corrupt())?)
    }

    fn summary(&self, kind: &str, id: &str) -> Result<(u64, String)> {
        let rows = self.sql.query(
            "SELECT depth,first_key FROM v2_objects WHERE stage=?1 AND id=?2 AND kind=?3",
            &[Value::text(self.stage), Value::text(id), Value::text(kind)],
        )?;
        let Some([height, Value::Text(key)]) = rows.first().map(Vec::as_slice) else {
            return Err(corrupt().into());
        };
        let height = height.as_u64().filter(|h| (1..=16).contains(h)).ok_or_else(corrupt)?;
        Ok((height, key.clone()))
    }

    fn listed(&self, id: &str) -> Result<bool> {
        Ok(!self
            .sql
            .query(
                "SELECT 1 FROM v2_verify_pages WHERE operation=?1 AND id=?2",
                &[Value::text(self.op), Value::text(id)],
            )?
            .is_empty())
    }
}

// Keep set membership, not multiplicity: a version can occur in several slots.
const LISTED: u64 = 1;
const PRIOR: u64 = 2;
const CANDIDATE: u64 = 4;

fn unmatched(flags: u64) -> u64 {
    u64::from((flags & LISTED != 0) != (flags & (PRIOR | CANDIDATE) == CANDIDATE))
}

#[derive(Default)]
struct Versions {
    flags: BTreeMap<String, u64>,
    references: usize,
}

impl Versions {
    fn add(
        &mut self,
        store: &Store<'_, impl Sql>,
        walk: &mut Walk,
        id: &str,
        flag: u64,
    ) -> Result<()> {
        let previous = if let Some(value) = self.flags.get(id) {
            *value
        } else {
            let rows = store.sql.query(
                "SELECT flags FROM v2_verify_versions WHERE operation=?1 AND id=?2",
                &[Value::text(store.op), Value::text(id)],
            )?;
            match rows.first() {
                Some(row) => row.first().and_then(Value::as_u64).ok_or_else(corrupt)?,
                None => 0,
            }
        };
        let flags = previous | flag;
        self.references += 1;
        if flags == previous {
            return Ok(());
        }
        walk.unmatched_versions =
            walk.unmatched_versions.checked_sub(unmatched(previous)).ok_or_else(corrupt)?
                + unmatched(flags);
        self.flags.insert(id.into(), flags);
        Ok(())
    }

    fn save(self, store: &Store<'_, impl Sql>) -> Result<()> {
        for (id, flags) in self.flags {
            store.sql.exec(
                "INSERT INTO v2_verify_versions(operation,id,flags) VALUES (?1,?2,?3)
                 ON CONFLICT(operation,id) DO UPDATE SET flags=excluded.flags",
                &[Value::text(store.op), Value::Text(id), Value::int(flags)],
            )?;
        }
        Ok(())
    }
}

fn array<'a>(value: &'a Json, key: &str) -> Result<&'a [Json]> {
    value.get(key).and_then(Json::as_array).map(Vec::as_slice).ok_or_else(|| corrupt().into())
}

struct Inventory {
    page: Json,
}

impl Inventory {
    fn read(
        store: &Store<'_, impl Sql>,
        walk: &mut Walk,
        versions: &mut Versions,
        id: &str,
    ) -> Result<Self> {
        let page = store.read("inventory", id, false)?;
        walk.next = page.get("next").and_then(Json::as_str).map(str::to_owned);
        for value in array(&page, "versions")? {
            let id = value.as_str().ok_or_else(corrupt)?;
            store.uploaded("resource", id)?;
            versions.add(store, walk, id, LISTED)?;
        }
        Ok(Self { page })
    }

    fn save(&self, store: &Store<'_, impl Sql>, walk: &mut Walk) -> Result<()> {
        for item in array(&self.page, "pages")? {
            store.sql.exec(
                "INSERT INTO v2_verify_pages(operation,position,id) VALUES (?1,?2,?3)",
                &[
                    Value::text(store.op),
                    Value::int(walk.listed),
                    Value::text(item.as_str().ok_or_else(corrupt)?),
                ],
            )?;
            walk.listed += 1;
        }
        Ok(())
    }
}

struct Edge {
    kind: String,
    id: String,
    prior: bool,
    height: u64,
}

impl Edge {
    fn enqueue(
        store: &Store<'_, impl Sql>,
        walk: &mut Walk,
        kind: &str,
        id: &str,
        prior: bool,
    ) -> Result<()> {
        let key = [
            Value::text(store.op),
            Value::text(kind),
            Value::text(id),
            Value::int(u64::from(prior)),
        ];
        if !store.sql.query(
            "DELETE FROM v2_verify_queue WHERE operation=?1 AND kind=?2 AND id=?3 AND prior<>?4 RETURNING 1",
            &key,
        )?.is_empty() {
            walk.pending = walk.pending.checked_sub(1).ok_or_else(corrupt)?;
            return Ok(());
        }
        let (height, first_key) = store.summary(kind, id)?;
        let [op, kind, id, prior] = key;
        store.sql.exec(
            "INSERT INTO v2_verify_queue(operation,kind,id,prior,height,first_key)
             VALUES (?1,?2,?3,?4,?5,?6)",
            &[op, kind, id, prior, Value::int(height), Value::Text(first_key)],
        )?;
        walk.pending += 1;
        Ok(())
    }

    fn children(&self, store: &Store<'_, impl Sql>, walk: &mut Walk, page: &Json) -> Result<()> {
        for child in array(page, "children")? {
            let id = child.get("page").and_then(Json::as_str).ok_or_else(corrupt)?;
            Self::enqueue(store, walk, &self.kind, id, self.prior)?;
        }
        Ok(())
    }

    fn next(store: &Store<'_, impl Sql>, limit: u64) -> Result<Vec<Self>> {
        let rows = store.sql.query(
            "SELECT kind,id,prior,height FROM v2_verify_queue WHERE operation=?1
             ORDER BY height DESC,kind,id LIMIT ?2",
            &[Value::text(store.op), Value::int(limit)],
        )?;
        rows.into_iter()
            .map(|row| {
                let [Value::Text(kind), Value::Text(id), prior, height] =
                    <[Value; 4]>::try_from(row).map_err(|_| corrupt())?
                else {
                    return Err(corrupt().into());
                };
                Ok(Self {
                    kind,
                    id,
                    prior: prior.as_u64().ok_or_else(corrupt)? != 0,
                    height: height.as_u64().ok_or_else(corrupt)?,
                })
            })
            .collect()
    }
}

// Equal subtrees still cancel. For each visited leaf, check the corresponding
// slot through the other admitted index, independent of page splits and merges.
#[derive(Serialize, Deserialize)]
struct Updates {
    prior: String,
    candidate: String,
    remaining: u64,
}

impl Updates {
    fn check(&mut self, store: &Store<'_, impl Sql>, entry: &Json, prior: bool) -> Result<()> {
        let resource = text(entry, "key")?;
        let other = if prior { &self.candidate } else { &self.prior };
        let opposite = store
            .objects
            .entry("resources", other, resource)?
            .ok_or_else(|| conflict("stale_owner"))?;
        if prior || opposite == *entry {
            return Ok(());
        }
        let rows = store.sql.query(
            "SELECT action,reduced FROM v2_effective_dispatches WHERE operation=?1 AND resource=?2",
            &[Value::text(store.op), Value::text(resource)],
        )?;
        match rows.first().map(Vec::as_slice) {
            Some([Value::Text(action), reduced]) if action == "update" => {
                if reduced.as_u64() == Some(0) {
                    self.remaining = self.remaining.checked_sub(1).ok_or_else(mismatch)?;
                }
            }
            // The checkpoint already checked this generation against the
            // prior ownership tree. Both directions must still have a slot.
            None if checkpoint::lookup(&store.objects, "affected", store.affected, resource)?
                .is_some() => {}
            _ => return Err(conflict("outside_scope")),
        }
        store.uploaded("resource", text(entry.get("value").ok_or_else(corrupt)?, "version")?)?;
        Ok(())
    }
}

fn slots(
    store: &Store<'_, impl Sql>,
    walk: &mut Walk,
    versions: &mut Versions,
    entries: &[Json],
    prior: bool,
) -> Result<()> {
    for entry in entries {
        if let Some(updates) = &mut walk.updates {
            updates.check(store, entry, prior)?;
        }
        let slot = entry.get("value").ok_or_else(corrupt)?;
        let id = text(slot, "version")?;
        if !prior
            && slot.get("length").and_then(Json::as_u64)
                != Some(store.objects.length("resource", id)? as u64)
        {
            return Err(conflict("incomplete"));
        }
        versions.add(store, walk, id, if prior { PRIOR } else { CANDIDATE })?;
    }
    Ok(())
}

pub(super) fn begin(
    sql: &impl Sql,
    stage: &str,
    op: &str,
    manifest: &Json,
    checkpoint: &Json,
) -> Result<Walk> {
    schema(sql)?;
    let store = Store::open(sql, stage, op, &checkpoint["affected"])?;
    let old = recovery::predecessor(sql, checkpoint)?;
    let new = store.read("head", text(manifest, "candidate_head")?, false)?;
    let mut walk = Walk {
        candidate_epoch: new.get("ownership_epoch").and_then(Json::as_u64).ok_or_else(mismatch)?,
        ..Walk::default()
    };
    if checkpoint["result"] == "success"
        && manifest["delta_root"].is_null()
        && (!checkpoint["plan_root"].is_null()
            || old.pointer("/roots/resources") != new.pointer("/roots/resources"))
    {
        let root = |head: &Json| {
            head.pointer("/roots/resources")
                .and_then(Json::as_str)
                .map(str::to_owned)
                .ok_or_else(mismatch)
        };
        let rows = sql.query(
            "SELECT count(DISTINCT resource) FROM v2_effective_dispatches WHERE operation=?1 AND reduced=0",
            &[Value::text(op)],
        )?;
        let remaining =
            rows.first().and_then(|r| r.first()).and_then(Value::as_u64).ok_or_else(corrupt)?;
        let updates = Updates { prior: root(&old)?, candidate: root(&new)?, remaining };
        if updates.prior != updates.candidate {
            walk.updates = Some(updates);
        } else if remaining != 0 {
            return Err(conflict("incomplete"));
        }
    }
    let mut versions = Versions::default();
    let inventory =
        Inventory::read(&store, &mut walk, &mut versions, text(manifest, "inventory")?)?;
    let mut roots = Vec::new();
    let mut prior_page = None;
    let mut leaf_roots = true;
    let mut changed = 0;
    let mut pending_slots = false;
    let pages = array(&inventory.page, "pages")?;
    for kind in ["resources", "availability", "ownership", "owner_delta"] {
        let prior = old.get("roots").and_then(|r| r.get(kind)).and_then(Json::as_str);
        let next = if kind == "owner_delta" {
            manifest.get("delta_root").and_then(Json::as_str)
        } else {
            new.get("roots").and_then(|r| r.get(kind)).and_then(Json::as_str)
        };
        if next == prior {
            continue;
        }
        let Some(id) = next else { continue };
        let height = store.summary(kind, id)?.0;
        let old_height = match prior {
            Some(old_id) => store.summary(kind, old_id)?.0,
            None => 0,
        };
        // A promoted subtree can itself become the new root. Do not require a
        // second upload until the predecessor's taller branches have been opened.
        if height >= old_height {
            if walk.next.is_none() && !pages.iter().any(|v| v.as_str() == Some(id)) {
                return Err(mismatch());
            }
            store.uploaded(kind, id)?;
        }
        changed += 1;
        leaf_roots &= height == 1 && old_height <= 1;
        if kind == "resources" {
            // One metadata read remains after the two heads and inventory. Consume
            // a first-deploy leaf or expand the old root, never a possible shared
            // child of a taller candidate. A full leaf may need a separate call.
            if prior.is_none() && height == 1 && walk.next.is_none() {
                let page = store.read(kind, id, false)?;
                let entries = array(&page, "entries")?;
                if entries.len() + versions.references <= 256 {
                    slots(&store, &mut walk, &mut versions, entries, false)?;
                    walk.reached += 1;
                    continue;
                }
            }
            pending_slots = true;
        }
        roots.push((kind, id, false));
        if let Some(old_id) = prior {
            if kind == "resources" && old_height >= height {
                let page = store.read(kind, old_id, true)?;
                if old_height > 1 {
                    prior_page = Some((
                        Edge {
                            kind: kind.into(),
                            id: old_id.into(),
                            prior: true,
                            height: old_height,
                        },
                        page,
                    ));
                    continue;
                }
                let entries = array(&page, "entries")?;
                if entries.len() + versions.references <= 256 {
                    slots(&store, &mut walk, &mut versions, entries, true)?;
                    continue;
                }
            }
            roots.push((kind, old_id, true));
        }
    }
    if walk.next.is_none()
        && ((leaf_roots && pages.len() != changed)
            || (!pending_slots && walk.unmatched_versions != 0))
    {
        return Err(mismatch());
    }
    inventory.save(&store, &mut walk)?;
    versions.save(&store)?;
    for (kind, id, prior) in roots {
        Edge::enqueue(&store, &mut walk, kind, id, prior)?;
    }
    if let Some((edge, page)) = prior_page {
        edge.children(&store, &mut walk, &page)?;
    }
    Ok(walk)
}

impl Walk {
    pub(super) fn step(
        &mut self,
        sql: &impl Sql,
        stage: &str,
        op: &str,
        checkpoint: &Json,
        manifest: &Json,
        limit: u64,
    ) -> Result<bool> {
        let store = Store::open(sql, stage, op, &checkpoint["affected"])?;
        let mut versions = Versions::default();
        if let Some(next) = self.next.take() {
            let link = Inventory::read(&store, self, &mut versions, &next)?;
            link.save(&store, self)?;
            versions.save(&store)?;
            return Ok(false);
        }
        let edges = Edge::next(&store, limit)?;
        if edges.len() as u64 != self.pending.min(limit) {
            return Err(corrupt().into());
        }
        // At most one parent spills its children per commit. Don't consume a lower
        // page from that tree until the newly exposed edges have been merged.
        let mut branch: Option<(&Edge, Json)> = None;
        let mut consumed = 0;
        for edge in &edges {
            if branch
                .as_ref()
                .is_some_and(|(parent, _)| edge.height > 1 || parent.kind == edge.kind)
            {
                break;
            }
            if !edge.prior && !store.listed(&edge.id)? {
                return Err(mismatch());
            }
            let page = store.read(&edge.kind, &edge.id, edge.prior)?;
            if edge.height > 1 {
                branch = Some((edge, page));
            } else if edge.kind == "resources" {
                let entries = array(&page, "entries")?;
                if versions.references + entries.len() > 256 {
                    break;
                }
                slots(&store, self, &mut versions, entries, edge.prior)?;
            } else if edge.kind == "owner_delta" {
                for entry in array(&page, "entries")? {
                    checkpoint::validate_delta(sql, checkpoint, manifest, entry)?;
                    self.created |= entry.pointer("/value/before").is_some_and(Json::is_null);
                    self.deleted |= entry.pointer("/value/after").is_some_and(Json::is_null);
                }
            }
            self.reached += u64::from(!edge.prior);
            consumed += 1;
        }
        self.pending = self.pending.checked_sub(consumed).ok_or_else(corrupt)?;
        let done = self.pending == 0 && branch.is_none();
        if done {
            let epoch =
                checkpoint.get("ownership_epoch").and_then(Json::as_u64).ok_or_else(corrupt)?;
            let expected = if self.deleted {
                next(epoch)?
            } else if self.created {
                epoch.max(1)
            } else {
                epoch
            };
            if self.candidate_epoch != expected {
                return Err(conflict("manifest_mismatch"));
            }
        }
        if done && self.updates.as_ref().is_some_and(|u| u.remaining != 0) {
            return Err(conflict("incomplete"));
        }
        if done && (self.reached != self.listed || self.unmatched_versions != 0) {
            return Err(mismatch());
        }
        // Business refusals commit. Only SQL and invariant errors may follow this point.
        for edge in edges.iter().take(usize::try_from(consumed).map_err(|_| corrupt())?) {
            store.sql.exec(
                "DELETE FROM v2_verify_queue WHERE operation=?1 AND kind=?2 AND id=?3",
                &[Value::text(op), Value::text(&edge.kind), Value::text(&edge.id)],
            )?;
        }
        if let Some((edge, page)) = branch {
            edge.children(&store, self, &page)?;
        }
        versions.save(&store)?;
        Ok(done)
    }
}
