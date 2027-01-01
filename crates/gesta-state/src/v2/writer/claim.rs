//! Commit the private typed key before requesting the global resource id. A lost
//! reply leaves an inactive reservation, never a second candidate or active owner.
pub(super) mod copy;
pub(super) mod existing;
pub(super) mod unused;
use super::*;
use crate::sql::Value;
use serde_json::Value as Json;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Claim {
    pub(super) operation: String,
    resource: String,
    instance: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Key {
    name: String,
    parent: Option<String>,
    stage: String,
    #[serde(rename = "type")]
    token: String,
}

fn token(text: &str) -> bool {
    text.len() <= 128
        && text.split('.').all(|part| {
            let mut chars = part.bytes();
            chars.next().is_some_and(|c| c.is_ascii_alphabetic())
                && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        })
}

pub(super) fn schema(sql: &impl Sql) -> Result<()> {
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_declarations (
        resource TEXT PRIMARY KEY NOT NULL, operation TEXT NOT NULL, instance TEXT UNIQUE NOT NULL,
        parent TEXT NOT NULL, token TEXT NOT NULL, name TEXT NOT NULL, status TEXT NOT NULL,
        confirmed INTEGER NOT NULL DEFAULT 0, depth INTEGER NOT NULL, UNIQUE(parent,token,name))",
        &[],
    )?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_retired(resource TEXT PRIMARY KEY NOT NULL, operation TEXT NOT NULL)",&[])?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_replacements(operation TEXT NOT NULL,resource TEXT PRIMARY KEY NOT NULL,instance TEXT UNIQUE NOT NULL,confirmed INTEGER NOT NULL)",&[])?;
    Ok(())
}

pub(super) fn replacement(sql: &impl Sql, op: &str, resource: &str, instance: &str) -> Result<()> {
    schema(sql)?;
    if sql.query("SELECT 1 FROM v2_replacements WHERE operation=?1 AND resource=?2 AND instance=?3 AND confirmed=1",
        &[Value::text(op),Value::text(resource),Value::text(instance)])?.is_empty(){
        return Err(conflict("stale_owner"));
    }
    Ok(())
}

fn ready(sql: &impl Sql, grant: &Grant, op: &str) -> Result<Json> {
    let header = operation::load(sql, grant, op)?;
    match header.get("phase").and_then(Json::as_str) {
        Some("reserved" | "applying") => Ok(header),
        Some("recovering") if grant.mode == Mode::RecoveryOnly => Ok(header),
        Some("opening" | "ready" | "frozen") => Err(conflict("bounds_pending")),
        _ => Err(conflict("reserved")),
    }
}

pub(super) fn reserve(sql: &impl Sql, grant: &Grant, body: &Json) -> Result<Response> {
    let text = |k: &str| body.get(k).and_then(Json::as_str).ok_or_else(bad_request);
    let op = text("operation")?;
    if grant.mode == Mode::RecoveryOnly && body.get("key").is_none() {
        return Err(conflict("recovery_only"));
    }
    let key = body.get("key").ok_or_else(bad_request)?;
    let parsed = Key::deserialize(key).map_err(|_| bad_request())?;
    let resource = text("resource")?;
    let instance = text("instance")?;
    if body.as_object().map(|b| b.len()) != Some(6)
        || json!(parsed) != *key
        || !token(&parsed.token)
        || !crate::valid_fqn(&parsed.name)
        || !work::valid(resource)
        || instance.len() != 16
        || !instance.bytes().all(|b| matches!(b,b'a'..=b'z'|b'2'..=b'7'))
        || parsed.parent.as_ref().is_some_and(|p| !work::valid(p))
    {
        return Err(bad_request());
    }
    if parsed.stage != grant.fence.stage || text("stage")? != parsed.stage {
        return Err(conflict("wrong_stage"));
    }
    ready(sql, grant, op)?;
    schema(sql)?;
    let parent = parsed.parent.as_deref().unwrap_or("");
    let args = [
        Value::text(resource),
        Value::text(op),
        Value::text(instance),
        Value::text(parent),
        Value::text(parsed.token),
        Value::text(parsed.name),
    ];
    if !sql.query("SELECT 1 FROM v2_retired WHERE resource=?1", &args[..1])?.is_empty() {
        return Err(conflict("retired"));
    }
    if sql.query("SELECT 1 FROM v2_dispatches WHERE resource=?1 AND operation=?2 AND instance=?3 AND action='create' LIMIT 1",&args[..3])?.is_empty(){return Err(conflict("outside_scope"))}
    let exact=sql.query("SELECT confirmed FROM v2_declarations WHERE resource=?1 AND operation=?2 AND instance=?3 AND parent=?4 AND token=?5 AND name=?6 AND status='reserved'",&args)?;
    let claim =
        Claim { operation: op.into(), resource: resource.into(), instance: instance.into() };
    if let Some(row) = exact.first() {
        if row.first().and_then(Value::as_u64) == Some(1) {
            return Ok(answer(&claim, &grant.fence.stage, key));
        }
    } else {
        if grant.mode != Mode::Active {
            return Err(conflict("recovery_only"));
        }
        let depth = if parent.is_empty() {
            1
        } else {
            let row=sql.query("SELECT depth FROM v2_declarations WHERE resource=?1 AND (status='published' OR (operation=?2 AND confirmed=1))",&[Value::text(parent),Value::text(op)])?;
            let depth = row
                .first()
                .and_then(|r| r.first())
                .and_then(Value::as_u64)
                .filter(|d| *d < 32)
                .ok_or_else(|| conflict("invalid_parent"))?;
            depth + 1
        };
        let mut values = Vec::from(args);
        values.push(Value::int(depth));
        if sql.query("INSERT OR IGNORE INTO v2_declarations(resource,operation,instance,parent,token,name,status,depth) VALUES (?1,?2,?3,?4,?5,?6,'reserved',?7) RETURNING 1",&values)?.is_empty(){return Err(conflict("key_reserved"))}
        sql.exec(
            "UPDATE v2_writer_work SET reservations=reservations+1 WHERE stage=?1",
            &[Value::text(&grant.fence.stage)],
        )?;
    }
    Ok(send(None, Action::Claim { grant: grant.clone(), claim }))
}

fn registry_schema(sql: &impl Sql) -> Result<()> {
    copy::registry(sql)?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_claims(resource TEXT PRIMARY KEY NOT NULL,operation TEXT NOT NULL,instance TEXT UNIQUE NOT NULL,stage TEXT NOT NULL,status TEXT NOT NULL,owner_generation INTEGER NOT NULL)",&[])?;
    sql.exec("CREATE TABLE IF NOT EXISTS v2_unused_claims(resource TEXT PRIMARY KEY,receipt BLOB NOT NULL)",&[])?;
    Ok(())
}

// The capacity debit is the last reservation. When every provisional owner
// has retired, a stage-only swap need not obtain a registry decision receipt.
// The stage keeps its opening until it has confirmed the refund.
pub(super) fn retire_reservation(sql: &impl Sql, stage: &str, operation: &str) -> Result<()> {
    if sql
        .query(
            "UPDATE v2_writer_work SET reservations=reservations-1,
        pending=CASE WHEN reservations=2 THEN NULL ELSE pending END
        WHERE stage=?1 AND pending=?2 AND reservations>1 AND decision_head IS NULL RETURNING 1",
            &[Value::text(stage), Value::text(operation)],
        )?
        .is_empty()
    {
        return Err(SqlError("invalid registry reservation".into()).into());
    }
    Ok(())
}

// Apply tombstones only when the installed generation is released. A staged
// batch does not change the globally reserved logical id or its disposition.
pub(super) fn retire_installed(sql: &impl Sql, stage: &str, operation: &str) -> Result<()> {
    registry_schema(sql)?;
    copy::install(sql, stage, operation)?;
    sql.exec("CREATE INDEX IF NOT EXISTS v2_removed_owners ON v2_owner_changes(stage,generation,resource)
              WHERE CAST(claim AS TEXT)='null'",&[])?;
    sql.exec("UPDATE v2_claims SET status='retired',operation=?2 WHERE stage=?1 AND status='installed'
              AND resource IN (SELECT c.resource FROM v2_owner_changes c JOIN v2_owner_heads h USING(stage,generation)
              WHERE c.stage=?1 AND CAST(c.claim AS TEXT)='null')",&[Value::text(stage),Value::text(operation)])?;
    Ok(())
}

pub(super) fn participant(
    sql: &impl Sql,
    grant: &Grant,
    locator: Option<&str>,
    claim: &Claim,
) -> Result<Response> {
    let stage = &grant.fence.stage;
    let args =
        [Value::text(&claim.resource), Value::text(&claim.operation), Value::text(&claim.instance)];
    if locator.is_some() {
        ready(sql, grant, &claim.operation)?;
        let rows=sql.query("UPDATE v2_declarations SET confirmed=1 WHERE resource=?1 AND operation=?2 AND instance=?3 AND status='reserved' RETURNING parent,token,name",&args)?;
        let Some([Value::Text(parent), Value::Text(token), Value::Text(name)]) =
            rows.first().map(Vec::as_slice)
        else {
            return Err(conflict("reservation_mismatch"));
        };
        return Ok(answer(
            claim,
            stage,
            &json!({"name":name,"parent":(!parent.is_empty()).then_some(parent),"type":token,"stage":stage}),
        ));
    }
    let binding = current(sql, &grant.fence)?.binding;
    capacity::require_admitted(sql, grant, &claim.operation)?;
    if publication::decided(sql, stage, &claim.operation)? {
        return Err(conflict("decided"));
    }
    if shadow::current_owner(sql, stage, &claim.resource)?.is_some() {
        return Err(conflict("id_collision"));
    }
    registry_schema(sql)?;
    if !sql
        .query(
            "SELECT 1 FROM v2_unused_claims WHERE resource=?1
        UNION ALL SELECT 1 FROM v2_claims WHERE resource=?1 AND status='retired'",
            &args[..1],
        )?
        .is_empty()
    {
        return Err(conflict("retired"));
    }
    if !sql
        .query("SELECT 1 FROM v2_copy_claims WHERE instance=?1", &[Value::text(&claim.instance)])?
        .is_empty()
    {
        return Err(conflict("id_collision"));
    }
    let mut values = Vec::from(args);
    values.push(Value::text(stage));
    if sql.query("SELECT 1 FROM v2_claims WHERE resource=?1 AND operation=?2 AND instance=?3 AND stage=?4 AND status='reserved'",&values)?.is_empty(){
        if grant.mode!=Mode::Active{return Err(conflict("recovery_only"))}
        if sql.query("INSERT OR IGNORE INTO v2_claims(resource,operation,instance,stage,status,owner_generation) VALUES(?1,?2,?3,?4,'reserved',1) RETURNING 1",&values)?.is_empty(){return Err(conflict("id_collision"))}
        sql.exec("UPDATE v2_writer_work SET reservations=reservations+1,pending=?2 WHERE stage=?1",&[Value::text(stage),Value::text(&claim.operation)])?;
    }
    Ok(send(Some(&binding.locator), Action::Claim { grant: grant.clone(), claim: claim.clone() }))
}

fn answer(claim: &Claim, stage: &str, key: &Json) -> Response {
    Response::json(
        200,
        &json!({
            "stage":stage,"owner_generation":1,"status":"reserved","operation":claim.operation,
            "resource":claim.resource,"instance":claim.instance,
            "declaration":{"operation":claim.operation,"instance":claim.instance,"resource":claim.resource,"status":"reserved","key":key}
        }),
    )
}
