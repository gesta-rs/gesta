use super::*;

const PAGE_ENTRIES: usize = 256;
const PAGE_BYTES: usize = 65_536;
const PREFIX: &[u8] = br#"{"entries":["#;
const SUFFIX: &[u8] = br#"],"kind":"leaf"}"#;

// Input keys are ordered, validated 32-digit ids. A branch of 256 such edges
// always fits the byte limit. Journal values can fill a leaf before entry 256.
#[derive(Serialize)]
struct Edge {
    first: String,
    page: String,
}

#[derive(Default)]
struct Index {
    children: Vec<Edge>,
    first: Option<String>,
    count: usize,
    page: Vec<u8>,
}

impl Index {
    fn push(&mut self, key: &str, value: &str) -> Result<()> {
        // Values are canonical JSON, either encoded below or previously saved
        // by this module. Do not parse the entire journal back into a DOM.
        let size = br#"{"key":"","value":}"#.len() + key.len() + value.len();
        if PREFIX.len() + size + SUFFIX.len() > PAGE_BYTES {
            return Err(corrupt().into());
        }
        if self.count == PAGE_ENTRIES || self.page.len() + 1 + size + SUFFIX.len() > PAGE_BYTES {
            self.flush();
        }
        if self.count == 0 {
            self.first = Some(key.to_owned());
            self.page.extend_from_slice(PREFIX);
        } else {
            self.page.push(b',');
        }
        self.page.extend_from_slice(br#"{"key":""#);
        self.page.extend_from_slice(key.as_bytes());
        self.page.extend_from_slice(br#"","value":"#);
        self.page.extend_from_slice(value.as_bytes());
        self.page.push(b'}');
        self.count += 1;
        Ok(())
    }

    fn flush(&mut self) {
        if let Some(first) = self.first.take() {
            self.page.extend_from_slice(SUFFIX);
            self.children.push(Edge { first, page: digest(&self.page) });
            self.page.clear();
            self.count = 0;
        }
    }

    fn finish(mut self) -> Result<Json> {
        self.flush();
        while self.children.len() > 1 {
            self.children = self
                .children
                .chunks(PAGE_ENTRIES)
                .map(|children| {
                    #[derive(Serialize)]
                    struct Branch<'a> {
                        children: &'a [Edge],
                        kind: &'static str,
                    }
                    let bytes = serde_json::to_vec(&Branch { children, kind: "branch" })
                        .map_err(|_| corrupt())?;
                    Ok(Edge {
                        first: children.first().ok_or_else(corrupt)?.first.clone(),
                        page: digest(&bytes),
                    })
                })
                .collect::<Result<_>>()?;
        }
        Ok(self.children.pop().map_or(Json::Null, |edge| Json::String(edge.page)))
    }
}

pub(in super::super) fn root<'a>(
    entries: impl IntoIterator<Item = (&'a str, Json)>,
) -> Result<Json> {
    let mut index = Index::default();
    for (key, value) in entries {
        index.push(key, &value.to_string())?;
    }
    index.finish()
}

fn scan(sql: &impl Sql, query: &str, op: &str, resource: Option<&str>) -> Result<Json> {
    let mut args = vec![Value::text(op), Value::text("")];
    if let Some(resource) = resource {
        args.push(Value::text(resource));
    }
    let mut index = Index::default();
    loop {
        let mut rows = sql.query(query, &args)?;
        for row in &rows {
            let [Value::Text(key), Value::Text(value)] = row.as_slice() else {
                return Err(corrupt().into());
            };
            index.push(key, value)?;
        }
        if rows.len() < 128 {
            return index.finish();
        }
        *args.get_mut(1).ok_or_else(corrupt)? = rows.last_mut().ok_or_else(corrupt)?.swap_remove(0);
    }
}

pub(super) fn journal(sql: &impl Sql, op: &str, resource: &str) -> Result<Json> {
    // Recompute only this resource's dispatch index. Its siblings retain their
    // current digests, including any committed by a concurrent dispatch.
    let inner = scan(
        sql,
        "SELECT dispatch,entry FROM v2_journal WHERE operation=?1 AND dispatch>?2 AND resource=?3
         ORDER BY dispatch LIMIT 128",
        op,
        Some(resource),
    )?;
    sql.exec(
        "INSERT INTO v2_journal_resources(operation,resource,entry) VALUES (?1,?2,?3)
              ON CONFLICT(operation,resource) DO UPDATE SET entry=excluded.entry",
        &[Value::text(op), Value::text(resource), Value::Text(inner.to_string())],
    )?;
    scan(
        sql,
        "SELECT resource,entry FROM v2_journal_resources WHERE operation=?1 AND resource>?2
               ORDER BY resource LIMIT 128",
        op,
        None,
    )
}

pub(in super::super) fn obligations_root(entries: &[Json]) -> Result<Json> {
    let mut index = Index::default();
    for entry in entries {
        let key = entry["key"].as_str().ok_or_else(corrupt)?;
        index.push(key, &entry["value"].to_string())?;
    }
    index.finish()
}

pub(in super::super) fn resolutions(sql: &impl Sql, op: &str) -> Result<Json> {
    scan(
        sql,
        "SELECT dispatch,entry FROM v2_resolutions WHERE operation=?1 AND dispatch>?2
               ORDER BY dispatch LIMIT 128",
        op,
        None,
    )
}
