use super::*;
use std::collections::BTreeMap;

const PAGE_BYTES: usize = 65_536;
const BATCH_BYTES: usize = 32_768;
const PAGE_ENTRIES: usize = 256;

fn page_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

// Empty bounds are unbounded. Every other lower bound is the exact minimum,
// not just a lower limit. Only the leftmost pending range may be consumed.
pub(super) struct Page {
    pub(super) id: String,
    first: String,
    upper: String,
    depth: u64,
}

impl Page {
    pub(super) fn root(id: &str) -> Result<Self> {
        if !page_id(id) {
            return Err(conflict("wrong_page"));
        }
        Ok(Self { id: id.into(), first: String::new(), upper: String::new(), depth: 1 })
    }

    fn size(&self) -> u64 {
        (self.id.len() + self.first.len() + self.upper.len() + 1) as u64
    }

    fn check_key(&self, previous: &str, key: &str) -> Result<()> {
        if !work::valid(key)
            || key <= previous
            || (previous.is_empty() && !self.first.is_empty() && key != self.first)
            || (!self.upper.is_empty() && key >= self.upper.as_str())
        {
            return Err(conflict("wrong_page"));
        }
        Ok(())
    }

    pub(super) fn children(&self, page: &Json, length: usize) -> Result<Vec<Self>> {
        if length > PAGE_BYTES || self.depth >= 16 {
            return Err(conflict("limit"));
        }
        if text(page, "kind")? != "branch" || page.as_object().map(|o| o.len()) != Some(2) {
            return Err(conflict("wrong_page"));
        }
        let children = page.get("children").and_then(Json::as_array).ok_or_else(bad_request)?;
        if children.is_empty() || children.len() > PAGE_ENTRIES {
            return Err(conflict("limit"));
        }
        let mut pages = Vec::with_capacity(children.len());
        let mut previous = "";
        let mut iter = children.iter().peekable();
        while let Some(edge) = iter.next() {
            let first = text(edge, "first")?;
            let id = text(edge, "page")?;
            self.check_key(previous, first)?;
            if !page_id(id) || edge.as_object().map(|o| o.len()) != Some(2) {
                return Err(conflict("wrong_page"));
            }
            let upper = match iter.peek() {
                Some(next) => text(next, "first")?,
                None => &self.upper,
            };
            pages.push(Self {
                id: id.into(),
                first: first.into(),
                upper: upper.into(),
                depth: self.depth + 1,
            });
            previous = first;
        }
        Ok(pages)
    }
}

impl Transfer {
    pub(super) fn first(&self, sql: &impl Sql) -> Result<Page> {
        let rows = sql.query(
            "SELECT page,first_key,upper_key,depth FROM v2_owner_frontier
             WHERE stage=?1 AND operation=?2 ORDER BY first_key LIMIT 1",
            &self.key(),
        )?;
        let Some([Value::Text(id), Value::Text(first), Value::Text(upper), depth]) =
            rows.first().map(Vec::as_slice)
        else {
            return Err(corrupt().into());
        };
        Ok(Page {
            id: id.clone(),
            first: first.clone(),
            upper: upper.clone(),
            depth: depth.as_u64().ok_or_else(corrupt)?,
        })
    }

    pub(super) fn reserve_pages(&mut self, pages: &[Page]) -> Result<()> {
        charge(&mut self.budget.frontier, pages.iter().map(Page::size).sum())?;
        self.pending += pages.len() as u64;
        Ok(())
    }

    pub(super) fn push(&self, sql: &impl Sql, pages: &[Page]) -> Result<()> {
        for page in pages {
            sql.exec(
                "INSERT INTO v2_owner_frontier(stage,operation,first_key,upper_key,page,depth)
                 VALUES(?1,?2,?3,?4,?5,?6)",
                &[
                    Value::text(&self.stage),
                    Value::text(&self.operation),
                    Value::text(&page.first),
                    Value::text(&page.upper),
                    Value::text(&page.id),
                    Value::int(page.depth),
                ],
            )?;
        }
        Ok(())
    }

    fn pop(&self, sql: &impl Sql, page: &Page) -> Result<()> {
        let [stage, op] = self.key();
        sql.exec(
            "DELETE FROM v2_owner_frontier WHERE stage=?1 AND operation=?2 AND first_key=?3",
            &[stage, op, Value::text(&page.first)],
        )?;
        Ok(())
    }

    fn replay(&self, sql: &impl Sql, step: &str, request: &str) -> Result<Option<Json>> {
        let [stage, op] = self.key();
        let rows = sql.query(
            "SELECT request,reply FROM v2_owner_replies WHERE stage=?1 AND operation=?2 AND step=?3",
            &[stage, op, Value::text(step)],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let [Value::Text(prior), reply] = row.as_slice() else { return Err(corrupt().into()) };
        if prior != request {
            return Err(conflict("batch_conflict"));
        }
        Ok(Some(decode(reply)?))
    }

    fn record(&self, sql: &impl Sql, step: &str, request: &str, reply: Vec<u8>) -> Result<()> {
        let [stage, op] = self.key();
        sql.exec(
            "INSERT INTO v2_owner_replies(stage,operation,step,request,reply) VALUES(?1,?2,?3,?4,?5)",
            &[stage, op, Value::text(step), Value::text(request), Value::Blob(reply)],
        )?;
        self.save(sql)
    }

    pub(super) fn expand(&mut self, sql: &impl Sql, page: &Json) -> Result<Json> {
        let canonical = bytes(page)?;
        let id = digest(&canonical);
        if let Some(reply) = self.replay(sql, &id, &id)? {
            return Ok(reply);
        }
        if self.pending == 0 || self.offset != 0 {
            return Err(conflict("wrong_page"));
        }
        let front = self.first(sql)?;
        if front.id != id {
            return Err(conflict("wrong_page"));
        }
        let children = front.children(page, canonical.len())?;
        self.pending -= 1;
        self.budget.frontier += front.size();
        self.reserve_pages(&children)?;
        // The SQL index holds spilled siblings. The reply exposes at most one window.
        let mut pending = Vec::with_capacity(PAGE_ENTRIES.min(self.pending as usize));
        pending.extend(children.iter().map(|child| child.id.as_str()));
        let [stage, op] = self.key();
        let rest = sql.query(
            "SELECT page FROM v2_owner_frontier WHERE stage=?1 AND operation=?2 AND first_key>?3
             ORDER BY first_key LIMIT ?4",
            &[
                stage,
                op,
                Value::text(&front.first),
                Value::int((PAGE_ENTRIES - pending.len()) as u64),
            ],
        )?;
        for row in &rest {
            pending.push(row.first().and_then(Value::as_str).ok_or_else(corrupt)?);
        }
        let reply = json!({"pending":pending});
        let encoded = bytes(&reply)?;
        charge(&mut self.budget.receipts, (encoded.len() + id.len()) as u64)?;
        self.pop(sql, &front)?;
        self.push(sql, &children)?;
        self.record(sql, &id, &id, encoded)?;
        Ok(reply)
    }

    pub(super) fn batch(&mut self, sql: &impl Sql, body: &Json) -> Result<Json> {
        let index = number(body, "index")?;
        let step = index.to_string();
        let semantic: BTreeMap<_, _> = body
            .as_object()
            .ok_or_else(bad_request)?
            .iter()
            .filter(|(name, _)| name.as_str() != "grant")
            .collect();
        let request = digest(&bytes(&semantic)?);
        if index < self.next_batch {
            return self.replay(sql, &step, &request)?.ok_or_else(|| corrupt().into());
        }
        if index != self.next_batch
            || number(body, "offset")? != self.offset as u64
            || self.pending == 0
        {
            return Err(conflict("stale_batch"));
        }
        let front = self.first(sql)?;
        if text(body, "leaf")? != front.id {
            return Err(conflict("wrong_leaf"));
        }
        let entries = body.get("entries").and_then(Json::as_array).ok_or_else(bad_request)?;
        let suffix = body.get("suffix").ok_or_else(bad_request)?;
        let limit = number(body, "limit")?.min(64);
        let length = bytes(entries)?.len();
        if entries.is_empty() || entries.len() as u64 > limit || length > BATCH_BYTES {
            return Err(conflict("limit"));
        }
        let end = self.offset + entries.len();
        let (remaining, cache) = if self.offset == 0 {
            let rest = suffix.as_array().ok_or_else(bad_request)?;
            let leaf = front.leaf(entries, rest)?;
            if leaf.len() as u64 > self.budget.cache {
                return Err(conflict("underquoted"));
            }
            charge(&mut self.budget.shadow, (leaf.len() - LEAF_OVERHEAD) as u64)?;
            check_prefix(entries.len(), limit, length, rest.first())?;
            (!rest.is_empty(), Some(leaf))
        } else {
            if !suffix.is_null() {
                return Err(conflict("batch_conflict"));
            }
            let rows = sql.query(
                "SELECT cache FROM v2_owner_transfers WHERE stage=?1 AND operation=?2",
                &self.key(),
            )?;
            let leaf: Json = decode(rows.first().and_then(|r| r.first()).ok_or_else(corrupt)?)?;
            let all = leaf.get("entries").and_then(Json::as_array).ok_or_else(corrupt)?;
            if all.get(self.offset..end) != Some(entries.as_slice()) {
                return Err(conflict("batch_conflict"));
            }
            check_prefix(entries.len(), limit, length, all.get(end))?;
            (end < all.len(), None)
        };
        let changes =
            entries.iter().map(|entry| self.change(sql, entry)).collect::<Result<Vec<_>>>()?;
        self.next_batch = next(self.next_batch)?;
        if remaining {
            self.offset = end;
        } else {
            self.offset = 0;
            self.leaf_index = next(self.leaf_index)?;
            self.pending -= 1;
            self.budget.frontier += front.size();
        }
        let reply = self.progress();
        let encoded = bytes(&reply)?;
        charge(&mut self.budget.receipts, (encoded.len() + request.len()) as u64)?;
        // Refusals commit. No business checks are allowed below this point.
        for (change, entry) in changes.into_iter().zip(entries) {
            if entry.pointer("/value/before").is_some_and(Json::is_null) {
                // Consume the provisional row in this bounded batch. Visibility
                // still comes exclusively from the owner generation flip.
                let [stage, resource, ..] = &change;
                sql.exec(
                    "UPDATE v2_claims SET status='installed' WHERE stage=?1 AND resource=?2
                          AND operation=?3 AND status='reserved'",
                    &[stage.clone(), resource.clone(), Value::text(&self.operation)],
                )?;
            }
            sql.exec(
                "INSERT INTO v2_owner_changes(stage,resource,generation,claim,disposition)
                 VALUES(?1,?2,?3,?4,?5)",
                &change,
            )?;
        }
        if !remaining {
            self.pop(sql, &front)?;
            sql.exec(
                "UPDATE v2_owner_transfers SET cache=NULL WHERE stage=?1 AND operation=?2",
                &self.key(),
            )?;
        } else if let Some(leaf) = cache {
            let [stage, op] = self.key();
            sql.exec(
                "UPDATE v2_owner_transfers SET cache=?3 WHERE stage=?1 AND operation=?2",
                &[stage, op, Value::Blob(leaf)],
            )?;
        }
        self.record(sql, &step, &request, encoded)?;
        Ok(reply)
    }

    fn change(&self, sql: &impl Sql, entry: &Json) -> Result<[Value; 5]> {
        let key = text(entry, "key")?;
        let delta = entry.get("value").ok_or_else(bad_request)?;
        let before = delta.get("before").ok_or_else(bad_request)?;
        let after = delta.get("after").ok_or_else(bad_request)?;
        let disposition = delta.get("disposition").ok_or_else(bad_request)?;
        let prior = visible_change(sql, &self.stage, key)?;
        if prior.as_ref().is_some_and(Json::is_null)
            || prior.as_ref() != (!before.is_null()).then_some(before)
        {
            return Err(conflict("stale_owner"));
        }
        // The stage verified the complete public delta before deciding. Its digest
        // binds the after claim, including all current and outstanding evidence ids.
        if !after.is_null()
            && (text(after, "stage")? != self.stage
                || text(after, "resource")? != key
                || text(after, "operation")? != self.operation)
        {
            return Err(conflict("stale_owner"));
        }
        if before.is_null() {
            let rows = sql.query(
                "SELECT instance,owner_generation FROM v2_claims WHERE resource=?1 AND stage=?2
                 AND operation=?3 AND status='reserved'",
                &[Value::text(key), Value::text(&self.stage), Value::text(&self.operation)],
            )?;
            let Some([Value::Text(instance), generation]) = rows.first().map(Vec::as_slice) else {
                return Err(conflict("stale_owner"));
            };
            if after.is_null()
                || generation.as_u64() != Some(number(after, "owner_generation")?)
                || (text(after, "kind")? == "provider"
                    && after.pointer("/instances/0/id").and_then(Json::as_str)
                        != Some(instance.as_str()))
            {
                return Err(conflict("stale_owner"));
            }
        } else if !after.is_null()
            && ["owner_generation", "kind", "type"]
                .iter()
                .any(|field| before.get(*field) != after.get(*field))
        {
            return Err(conflict("stale_owner"));
        }
        Ok([
            Value::text(&self.stage),
            Value::text(key),
            Value::int(self.generation),
            encode(after)?,
            encode(disposition)?,
        ])
    }
}

// The shadow quote charges the canonical entries array, without the leaf envelope.
const LEAF_OVERHEAD: usize = r#"{"entries":[],"kind":"leaf"}"#.len() - 2;

impl Page {
    fn leaf(&self, entries: &[Json], suffix: &[Json]) -> Result<Vec<u8>> {
        if entries.len() + suffix.len() > PAGE_ENTRIES {
            return Err(conflict("limit"));
        }
        let mut previous = "";
        let mut rows = Vec::with_capacity(entries.len() + suffix.len());
        for entry in entries.iter().chain(suffix) {
            let key = text(entry, "key")?;
            self.check_key(previous, key)?;
            previous = key;
            rows.push(entry);
        }
        #[derive(Serialize)]
        struct Leaf<'a> {
            entries: Vec<&'a Json>,
            kind: &'static str,
        }
        let canonical = bytes(&Leaf { entries: rows, kind: "leaf" })?;
        if canonical.len() > PAGE_BYTES {
            return Err(conflict("limit"));
        }
        if digest(&canonical) != self.id {
            return Err(conflict("batch_conflict"));
        }
        Ok(canonical)
    }
}

fn check_prefix(count: usize, limit: u64, length: usize, next: Option<&Json>) -> Result<()> {
    if let Some(entry) = next {
        let size = bytes(entry)?.len();
        if size + 2 > BATCH_BYTES {
            return Err(conflict("limit"));
        }
        if (count as u64) < limit && length + 1 + size <= BATCH_BYTES {
            return Err(conflict("batch_conflict"));
        }
    }
    Ok(())
}
