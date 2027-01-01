//! A stage holds the pin before the second registry sample. Its id cannot
//! authorize reads until both samples agree and the stage confirms activation.
use super::*;
use crate::http::REQUEST_HEADER;
use crate::sql::Value;
use crate::v2::objects::Objects;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::Value as Json;

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
struct Sample {
    binding: u64,
    membership: u64,
    sequence: u64,
    epoch: u64,
}
#[derive(Debug, Serialize, Deserialize)]
struct Create {
    filter: String,
    id: String,
    #[serde(deserialize_with = "Option::deserialize")]
    revision: Option<u64>,
}
#[derive(Debug, Serialize, Deserialize)]
struct Release {
    id: String,
}
#[derive(Debug, Serialize, Deserialize)]
enum Read {
    Pin(Sample, String),
    Declaration { sample: Sample, resource: String, owner: Option<Json> },
    Check(Sample),
    Activate(Sample),
    Release,
    Object { kind: String, digest: String },
}
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Message {
    stage: String,
    store: String,
    id: String,
    #[serde(deserialize_with = "Option::deserialize")]
    revision: Option<u64>,
    read: Read,
}

fn corrupt() -> SqlError {
    SqlError("invalid resource pin".into())
}
fn restart() -> Failure {
    conflict("restart")
}
pub(super) fn route(req: &Request) -> Option<(&str, &str)> {
    let (stage, path) = req.path.strip_prefix("/v2/stages/")?.split_once('/')?;
    match req.method {
        Method::Post if matches!(path, "pins" | "pins/release") => Some((stage, path)),
        Method::Get
            if path.starts_with("pages/")
                || path.starts_with("versions/")
                || path.starts_with("planning/") =>
        {
            Some((stage, path))
        }
        _ => None,
    }
}
fn sample(sql: &impl Sql, resolved: &Resolved) -> Result<Sample> {
    let b = &resolved.binding;
    publication::open_gate(sql, &b.stage)?;
    storage::registry(sql)?;
    let row=sql.query("SELECT coalesce((SELECT sequence FROM v2_gates WHERE stage=?1),0),coalesce((SELECT ownership_epoch FROM v2_writer_work WHERE stage=?1),0)",&[Value::text(&b.stage)])?.pop().ok_or_else(corrupt)?;
    let [seq, epoch] = row.as_slice() else { return Err(corrupt().into()) };
    Ok(Sample {
        binding: b.binding_generation,
        membership: resolved.membership_generation,
        sequence: seq.as_u64().ok_or_else(corrupt)?,
        epoch: epoch.as_u64().ok_or_else(corrupt)?,
    })
}
pub(super) fn begin(sql: &impl Sql, stage: &str, path: &str, req: &Request) -> Result<Response> {
    let resolved = resolve_current(sql, stage, None)?;
    let (id, revision, read) = if req.method == Method::Post {
        if !req.query.is_empty()
            || req.body.len() > 1024
            || !registry::header(req, REQUEST_HEADER).is_some_and(work::valid)
        {
            return Err(bad_request());
        }
        if path == "pins" {
            let c: Create = registry::parse(req)?;
            if !matches!(c.filter.as_str(), "resources" | "planning")
                || c.revision.is_some_and(|n| n > MAX)
                || c.revision.is_none() && c.filter != "planning"
            {
                return Err(bad_request());
            }
            (c.id, c.revision, Read::Pin(sample(sql, &resolved)?, c.filter))
        } else {
            (registry::parse::<Release>(req)?.id, None, Read::Release)
        }
    } else {
        let [(key, id)] = req.query.as_slice() else { return Err(bad_request()) };
        let (kind, digest) = path.rsplit_once('/').ok_or_else(bad_request)?;
        if key != "pin" || !req.body.is_empty() {
            return Err(bad_request());
        }
        let read = match kind {
            "planning/declarations" if work::valid(digest) => Read::Declaration {
                sample: sample(sql, &resolved)?,
                resource: digest.into(),
                owner: shadow::current_owner(sql, stage, digest)?,
            },
            "pages"
            | "versions"
            | "planning/ownership"
            | "planning/availability"
            | "planning/evidence_index"
            | "planning/evidence"
                if recovery::valid(digest, 64) =>
            {
                Read::Object { kind: kind.into(), digest: digest.into() }
            }
            _ => return Err(bad_request()),
        };
        (id.clone(), None, read)
    };
    if !work::valid(&id) {
        return Err(bad_request());
    }
    Ok(send(
        Some(&resolved.binding.locator),
        Action::Reader(Message {
            stage: stage.into(),
            store: resolved.binding.store,
            id,
            revision,
            read,
        }),
    ))
}
impl Message {
    fn forward(&self, locator: Option<&str>, read: Read) -> Response {
        send(
            locator,
            Action::Reader(Self {
                stage: self.stage.clone(),
                store: self.store.clone(),
                id: self.id.clone(),
                revision: self.revision,
                read,
            }),
        )
    }
}
fn head(sql: &impl Sql, stage: &str, id: &Json) -> Result<Json> {
    recovery::predecessor(sql, &json!({"stage":stage,"predecessor_head":id}))
}
fn pin(sql: &impl Sql, m: &Message, s: &Sample, filter: &str, now: u64) -> Result<Response> {
    let stage = &m.stage;
    let key = Value::text(stage);
    let count = sql.query(
        "SELECT count(*) FROM v2_read_pins WHERE stage=?1 AND expires>?2 AND released=0",
        &[key.clone(), Value::int(now)],
    )?;
    if count.first().and_then(|r| r.first()).and_then(Value::as_u64).ok_or_else(corrupt)? >= 64 {
        return Err(conflict("pin_limit"));
    }
    let id = if storage::load(sql, stage)?.is_some() {
        storage::snapshot(sql, stage)?.head
    } else {
        checkpoint::id(&storage::empty_head(stage))?
    };
    let h = head(sql, stage, &json!(id))?;
    let revision = h.get("revision").and_then(Json::as_u64).ok_or_else(corrupt)?;
    if m.revision.is_some_and(|r| r != revision)
        || h.get("ownership_epoch").and_then(Json::as_u64) != Some(s.epoch)
    {
        return Err(restart());
    }
    operation::schema(sql)?;
    let dirty = sql
        .query("SELECT generation,root FROM v2_dirty WHERE stage=?1", std::slice::from_ref(&key))?;
    let (generation, root) = match dirty.first().map(Vec::as_slice) {
        None => (0, None),
        Some([n, r]) => (n.as_u64().ok_or_else(corrupt)?, r.as_str()),
        _ => return Err(corrupt().into()),
    };
    if filter == "planning" && root.is_some() {
        return Err(conflict("recovery_required"));
    }
    let expires = now
        .checked_add(60000)
        .filter(|n| *n <= MAX)
        .ok_or_else(|| conflict("counter_exhausted"))?;
    let p = json!({
        "filter":filter,"stage":stage,"id":m.id,"revision":revision,
        "head":id,"availability":h.pointer("/roots/availability").ok_or_else(corrupt)?,
        "ownership_epoch":s.epoch,"gate_sequence":s.sequence,
        "dirty":{"generation":generation,"root":root},"expires_ms":expires
    });
    sql.exec(
        "INSERT INTO v2_read_pins(stage,id,expires,sample,pin) VALUES(?1,?2,?3,?4,?5)",
        &[key, Value::text(&m.id), Value::int(expires), storage::encode(s)?, storage::encode(&p)?],
    )?;
    reclaim::pin(sql, stage, &m.id, &id, expires)?;
    Ok(m.forward(None, Read::Check(s.clone())))
}

pub(super) fn step(
    sql: &impl Sql,
    locator: Option<&str>,
    m: &Message,
    now: u64,
) -> Result<Response> {
    if let (None, Read::Check(s)) = (locator, &m.read) {
        let resolved = resolve_current(sql, &m.stage, Some(s.membership))?;
        if resolved.binding.store != m.store || &sample(sql, &resolved)? != s {
            return Err(restart());
        }
        return Ok(m.forward(Some(&resolved.binding.locator), Read::Activate(s.clone())));
    }
    storage::stage(sql, locator.ok_or_else(bad_request)?, &m.stage, &m.store)?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_read_pins(stage TEXT NOT NULL,id TEXT NOT NULL,expires INTEGER NOT NULL,sample BLOB NOT NULL,pin BLOB NOT NULL,active INTEGER NOT NULL DEFAULT 0,released INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(stage,id))",&[])?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_live_pins ON v2_read_pins(stage,expires) WHERE released=0",
        &[],
    )?;
    let key = [Value::text(&m.stage), Value::text(&m.id)];
    let Some(row) = sql
        .query(
            "SELECT expires,sample,pin,active,released FROM v2_read_pins WHERE stage=?1 AND id=?2",
            &key,
        )?
        .pop()
    else {
        return match &m.read {
            Read::Pin(s, filter) => pin(sql, m, s, filter, now),
            _ => Err(restart()),
        };
    };
    let [expires, sample, pin, active, released] = row.as_slice() else {
        return Err(corrupt().into());
    };
    if matches!(m.read, Read::Release) {
        let pin: Json = storage::decode(pin)?;
        reclaim::unpin(
            sql,
            &m.stage,
            &m.id,
            pin.get("head").and_then(Json::as_str).ok_or_else(corrupt)?,
        )?;
        sql.exec(
            "UPDATE v2_read_pins SET released=1 WHERE stage=?1 AND id=?2 AND released=0",
            &key,
        )?;
        return Ok(Response::json(200, &json!({"released":true})));
    }
    if expires.as_u64().ok_or_else(corrupt)? <= now || released.as_u64() != Some(0) {
        return Err(restart());
    }
    let p: Json = storage::decode(pin)?;
    let live = active.as_u64() == Some(1);
    match &m.read {
        Read::Pin(_, filter) if p.get("filter").and_then(Json::as_str) != Some(filter) => {
            Err(restart())
        }
        Read::Pin(s, _) | Read::Activate(s)
            if m.revision.is_none_or(|r| p.get("revision").and_then(Json::as_u64) == Some(r)) =>
        {
            if !live {
                if storage::decode::<Sample>(sample)? != *s {
                    return Err(restart());
                }
                if matches!(m.read, Read::Pin(..)) {
                    return Ok(m.forward(None, Read::Check(s.clone())));
                }
                sql.exec("UPDATE v2_read_pins SET active=1 WHERE stage=?1 AND id=?2", &key)?;
            }
            Ok(Response::json(200, &p))
        }
        Read::Object { kind, digest } if live => object(sql, &m.stage, &p, digest, kind),
        Read::Declaration { sample: current, resource, owner } if live => {
            if p.get("filter").and_then(Json::as_str) != Some("planning") {
                return Err(conflict("not_reachable"));
            }
            // Owner and declaration are current projections. Never combine
            // either with a pin from before an intervening publication.
            let pinned = p.get("head").ok_or_else(corrupt)?;
            if storage::decode::<Sample>(sample)? != *current
                || pinned != &storage::snapshot(sql, &m.stage)?.head
            {
                return Err(restart());
            }
            let owner = owner.as_ref().ok_or_else(|| conflict("not_reachable"))?;
            let h = head(sql, &m.stage, pinned)?;
            let root = h.pointer("/roots/ownership").and_then(Json::as_str).ok_or_else(restart)?;
            let entry = Objects::open(sql, &m.stage)?
                .entry("ownership", root, resource)?
                .ok_or_else(restart)?;
            if entry.get("value").ok_or_else(corrupt)?
                != owner.get("owner_generation").ok_or_else(corrupt)?
            {
                return Err(restart());
            }
            let row=sql.query("SELECT operation,instance,parent,token,name FROM v2_declarations WHERE resource=?1 AND status='published'",&[Value::text(resource)])?.pop().ok_or_else(restart)?;
            let [
                Value::Text(op),
                Value::Text(instance),
                Value::Text(parent),
                Value::Text(token),
                Value::Text(name),
            ] = row.as_slice()
            else {
                return Err(corrupt().into());
            };
            let declaration = json!({"instance":instance,"operation":op,"resource":resource,"status":"published","key":{"stage":m.stage,"type":token,"name":name,"parent":(!parent.is_empty()).then_some(parent)}});
            Ok(Response::json(200, &json!({"head":pinned,"declaration":declaration,"owner":owner})))
        }
        _ => Err(restart()),
    }
}

fn object(sql: &impl Sql, stage: &str, p: &Json, digest: &str, kind: &str) -> Result<Response> {
    if kind.starts_with("planning/") && p.get("filter").and_then(Json::as_str) != Some("planning") {
        return Err(conflict("not_reachable"));
    }
    let (path, index, version) = match kind {
        "pages" => ("/roots/resources", "resources", None),
        "versions" => ("/roots/resources", "resources", Some("resource")),
        "planning/evidence_index" => ("/roots/evidence", "evidence_index", None),
        "planning/evidence" => ("/roots/evidence", "evidence_index", Some("evidence")),
        "planning/ownership" => ("/roots/ownership", "ownership", None),
        "planning/availability" => ("/roots/availability", "availability", None),
        _ => return Err(bad_request()),
    };
    let id = p.get("head").ok_or_else(corrupt)?;
    let revision = p.get("revision").ok_or_else(corrupt)?;
    let h = head(sql, stage, id)?;
    let body = if kind == "pages" && id == digest {
        h
    } else {
        let root =
            h.pointer(path).and_then(Json::as_str).ok_or_else(|| conflict("not_reachable"))?;
        let objects = Objects::open(sql, stage)?;
        // Reverse edges are indexed. Walk only the selected index, never across
        // another role that happened to admit the same bytes.
        let reachable=sql.query("WITH RECURSIVE path(id) AS (
            SELECT ?2 WHERE ?3=0 UNION SELECT page FROM v2_object_paths WHERE ?3=1 AND stage=?1 AND kind=?5 AND child IS NULL AND json_extract(CAST(entry AS TEXT),'$.value.version')=?2
            UNION SELECT e.page FROM path p JOIN v2_object_paths e ON e.stage=?1 AND e.kind=?5 AND e.child=p.id
        ) SELECT 1 FROM path WHERE id=?4 LIMIT 1",&[Value::text(stage),Value::text(digest),Value::int(u64::from(version.is_some())),Value::text(root),Value::text(index)])?;
        if reachable.is_empty() {
            return Err(conflict("not_reachable"));
        }
        if let Some(role) = version {
            let bytes = objects.get(role, digest)?;
            return Ok(Response::json(
                200,
                &json!({"revision":revision,"bytes":URL_SAFE_NO_PAD.encode(bytes)}),
            ));
        }
        serde_json::from_slice(&objects.get(index, digest)?).map_err(|_| corrupt())?
    };
    Ok(Response::json(
        200,
        &json!({"page":body,"availability":p.get("availability").ok_or_else(corrupt)?,
            "dirty":p.get("dirty").ok_or_else(corrupt)?,"revision":revision}),
    ))
}
