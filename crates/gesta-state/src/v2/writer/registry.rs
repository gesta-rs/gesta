use super::{
    Action, Fence, Grant, Lease, MAX, Mode, Phase, Receipt, Result, Snapshot, bad_request,
    conflict, current, live, next, refuse, resolve_current, route, send, storage,
};
use crate::http::{LEASE_HEADER, REQUEST_HEADER, Request, Response};
use crate::sql::{Sql, SqlError, Value};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Acquire {
    binding_generation: u64,
    graph_generation: u64,
    holder: String,
    membership_generation: u64,
    nonce: String,
    store: String,
    ttl_ms: u64,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Renew {
    grant: Grant,
    ttl_ms: u64,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Release {
    grant: Grant,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Break {
    expected_writer_generation: u64,
    store: String,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
enum Command {
    Acquire(Acquire),
    Renew(Renew),
    Release(Release),
    Break(Break),
}

fn valid_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub(super) fn parse<T: serde::de::DeserializeOwned + Serialize>(req: &Request) -> Result<T> {
    let args: T = serde_json::from_slice(&req.body).map_err(|_| bad_request())?;
    // Re-encoding through the sorted JSON map rejects extra fields and absent nulls.
    if serde_json::to_vec(&json!(&args)).map_err(|_| bad_request())? != req.body {
        return Err(bad_request());
    }
    Ok(args)
}

pub(super) fn header<'a>(req: &'a Request, key: &str) -> Option<&'a str> {
    let mut fields = req.headers.iter().filter(|(name, _)| name.eq_ignore_ascii_case(key));
    let (_, value) = fields.next()?;
    fields.next().is_none().then_some(value)
}

fn expiry(now: u64, ttl: u64) -> Result<u64> {
    if !(1000..=600_000).contains(&ttl) {
        return Err(bad_request());
    }
    now.checked_add(ttl).filter(|v| *v <= MAX).ok_or_else(|| conflict("counter_exhausted"))
}

impl Command {
    fn grant(&self) -> Option<&Grant> {
        match self {
            Self::Renew(Renew { grant, .. }) | Self::Release(Release { grant }) => Some(grant),
            _ => None,
        }
    }

    fn nonce(&self) -> Option<&str> {
        if let Self::Acquire(acquire) = self { Some(&acquire.nonce) } else { None }
    }
}

fn result(grant: &Grant) -> Response {
    Response::json(200, &json!({"grant":grant}))
}

fn resume(lease: &Lease, locator: &str) -> Result<Response> {
    let action = match &lease.phase {
        Phase::Fencing => Action::Bind(lease.fence.clone()),
        Phase::Activating(_) => {
            Action::Activate { grant: lease.grant(), receipt: None, terminal: false }
        }
        Phase::Promoting(receipt) => Action::Activate {
            grant: lease.grant().promote(),
            receipt: Some(receipt.clone()),
            terminal: false,
        },
        Phase::Renewing { previous_expiry } => {
            Action::ExtendLease { eligible: lease.grant(), previous_expiry: *previous_expiry }
        }
        Phase::Closing => Action::Close(lease.fence.clone()),
        _ => return Err(conflict("stale_writer")),
    };
    Ok(send(Some(locator), action))
}

struct Record {
    command: Command,
    generation: u64,
    response: Option<Vec<u8>>,
}

fn record(sql: &impl Sql, stage: &str, id: &str, by_nonce: bool) -> Result<Option<Record>> {
    let query = if by_nonce {
        "SELECT command, generation, response FROM v2_writer_requests WHERE stage=?1 AND nonce=?2 LIMIT 1"
    } else {
        "SELECT command, generation, response FROM v2_writer_requests WHERE stage=?1 AND request=?2"
    };
    let Some(row) = sql.query(query, &[Value::text(stage), Value::text(id)])?.pop() else {
        return Ok(None);
    };
    let invalid = || SqlError("invalid writer receipt".into());
    let [command, generation, response] = <[Value; 3]>::try_from(row).map_err(|_| invalid())?;
    Ok(Some(Record {
        command: storage::decode(&command)?,
        generation: generation.as_u64().ok_or_else(invalid)?,
        response: match response {
            Value::Null => None,
            Value::Blob(bytes) => Some(bytes),
            _ => return Err(invalid().into()),
        },
    }))
}

fn remember(sql: &impl Sql, stage: &str, id: &str, record: &Record) -> Result<()> {
    sql.exec(
        "INSERT INTO v2_writer_requests(stage,request,command,nonce,generation,response)
         VALUES (?1,?2,?3,?4,?5,?6)",
        &[
            Value::text(stage),
            Value::text(id),
            storage::encode(&record.command)?,
            record.command.nonce().map_or(Value::Null, Value::text),
            Value::int(record.generation),
            record.response.clone().map_or(Value::Null, Value::Blob),
        ],
    )?;
    Ok(())
}

fn replay(
    sql: &impl Sql,
    saved: &Record,
    command: &Command,
    lease: Option<&Lease>,
    locator: &str,
    now: u64,
) -> Result<Response> {
    if saved.command != *command {
        match (&saved.command, command) {
            (Command::Renew(old), Command::Renew(new)) if old.ttl_ms == new.ttl_ms => {
                lease.ok_or_else(|| conflict("stale_writer"))?.check(&new.grant, now)?;
            }
            (Command::Release(_), Command::Release(_)) => return Err(conflict("stale_writer")),
            _ => return Err(conflict("request_conflict")),
        }
    }
    if let Some(body) = &saved.response
        && matches!(command, Command::Release(_) | Command::Break(_))
    {
        return Ok(Response {
            status: 200,
            content_type: "application/json".into(),
            body: body.clone(),
        });
    }
    let lease = lease
        .filter(|l| l.fence.writer_generation == saved.generation)
        .ok_or_else(|| conflict("stale_writer"))?;
    current(sql, &lease.fence)?;
    live(lease.fence.expires_ms, now)?;
    if let Some(body) = &saved.response {
        let response = result(&lease.grant());
        if lease.phase != Phase::Ready || response.body != *body {
            return Err(conflict("grant_mismatch"));
        }
        return Ok(response);
    }
    resume(lease, locator)
}

pub(super) fn begin(sql: &impl Sql, req: &Request, now: u64) -> Result<Response> {
    let (stage, path) = route(req).ok_or_else(bad_request)?;
    if req.body.len() > 2048 || !req.query.is_empty() {
        return Err(bad_request());
    }
    let id = header(req, REQUEST_HEADER).filter(|id| valid_id(id)).ok_or_else(bad_request)?;
    let command = match path {
        "lease" => Command::Acquire(parse(req)?),
        "lease/renew" => Command::Renew(parse(req)?),
        "lease/release" => Command::Release(parse(req)?),
        "lease/break" => Command::Break(parse(req)?),
        _ => return Err(bad_request()),
    };
    let resolved = resolve_current(sql, stage, None)?;
    if let Some(grant) = command.grant() {
        if header(req, LEASE_HEADER) != Some(grant.token.to_string().as_str()) {
            return Err(refuse(400, "lease_mismatch"));
        }
        if grant.fence.stage != stage || grant.fence.store != resolved.binding.store {
            return Err(conflict("grant_mismatch"));
        }
    }
    storage::registry(sql)?;
    let prior = storage::load(sql, stage)?;
    let locator = &resolved.binding.locator;
    if let Some(saved) = record(sql, stage, id, false)? {
        return replay(sql, &saved, &command, prior.as_ref(), locator, now);
    }
    if let Some(nonce) = command.nonce()
        && let Some(saved) = record(sql, stage, nonce, true)?
    {
        let response = replay(sql, &saved, &command, prior.as_ref(), locator, now)?;
        remember(sql, stage, id, &saved)?;
        return Ok(response);
    }
    let fresh = prior.is_none();
    let lease = match &command {
        Command::Acquire(args) => {
            if !valid_id(&args.nonce) || !valid_id(&args.store) || args.holder.trim().is_empty() {
                return Err(bad_request());
            }
            let fence = Fence {
                binding_generation: args.binding_generation,
                expires_ms: expiry(now, args.ttl_ms)?,
                graph_generation: args.graph_generation,
                holder: args.holder.clone(),
                membership_generation: args.membership_generation,
                nonce: args.nonce.clone(),
                stage: stage.into(),
                store: args.store.clone(),
                writer_generation: next(prior.as_ref().map_or(0, |l| l.fence.writer_generation))?,
            };
            current(sql, &fence)?;
            if prior.as_ref().is_some_and(|l| l.phase != Phase::Closed && l.fence.expires_ms > now)
            {
                return Err(conflict("lease_busy"));
            }
            Lease {
                fence,
                token: prior.map_or(0, |l| l.token),
                operation: None,
                promoted: None,
                phase: Phase::Fencing,
            }
        }
        Command::Renew(args) => {
            let mut lease = prior.ok_or_else(|| conflict("stale_writer"))?;
            lease.check(&args.grant, now)?;
            current(sql, &lease.fence)?;
            let deadline = expiry(now, args.ttl_ms)?;
            if deadline <= lease.fence.expires_ms {
                return Err(bad_request());
            }
            lease.phase = Phase::Renewing { previous_expiry: lease.fence.expires_ms };
            lease.fence.expires_ms = deadline;
            lease
        }
        Command::Release(_) | Command::Break(_) => {
            let mut lease = prior.ok_or_else(|| conflict("stale_writer"))?;
            match &command {
                Command::Break(args) => {
                    if args.store != resolved.binding.store {
                        return Err(conflict("store_mismatch"));
                    }
                    if lease.fence.writer_generation != args.expected_writer_generation
                        || matches!(lease.phase, Phase::Closing | Phase::Closed)
                    {
                        return Err(conflict("stale_writer"));
                    }
                }
                Command::Release(args) => lease.check(&args.grant, now)?,
                _ => return Err(bad_request()),
            }
            current(sql, &lease.fence)?;
            lease.fence.writer_generation = next(lease.fence.writer_generation)?;
            lease.phase = Phase::Closing;
            lease
        }
    };
    if fresh {
        storage::initialize_work(sql, stage)?;
    }
    storage::save(sql, &lease)?;
    remember(
        sql,
        stage,
        id,
        &Record { command, generation: lease.fence.writer_generation, response: None },
    )?;
    resume(&lease, locator)
}

pub(super) fn admit(
    sql: &impl Sql,
    fence: &Fence,
    token: u64,
    snapshot: &Snapshot,
    now: u64,
) -> Result<Response> {
    let mut lease = storage::required(sql, &fence.stage)?;
    if lease.fence != *fence {
        return Err(conflict("stale_writer"));
    }
    let resolved = current(sql, fence)?;
    live(fence.expires_ms, now)?;
    match &lease.phase {
        Phase::Fencing if token > lease.token && token <= MAX => {
            storage::reconcile(sql, &fence.stage, snapshot)?;
            lease.token = token;
            lease.operation = snapshot.pending.clone();
            lease.phase = Phase::Activating(snapshot.clone());
            storage::save(sql, &lease)?;
        }
        Phase::Activating(report) if report == snapshot && lease.token == token => {}
        _ => return Err(conflict("ack_mismatch")),
    }
    resume(&lease, &resolved.binding.locator)
}

fn promoted(grant: &Grant, receipt: &Receipt, terminal: bool) -> Response {
    if terminal || matches!(receipt, Receipt::Publication { .. }) {
        Response::json(200, receipt)
    } else {
        result(grant)
    }
}

pub(super) fn promote(
    sql: &impl Sql,
    grant: &Grant,
    receipt: &Receipt,
    local_head: Option<&str>,
    now: u64,
) -> Result<Response> {
    let resolved = current(sql, &grant.fence)?;
    let mut lease = storage::required(sql, &grant.fence.stage)?;
    if grant.mode != Mode::RecoveryOnly || lease.fence != grant.fence || lease.token != grant.token
    {
        return Err(conflict("stale_writer"));
    }
    live(grant.fence.expires_ms, now)?;
    if lease.resuming(grant) && lease.promoted.as_ref() == Some(receipt) {
        return Ok(promoted(&lease.grant(), receipt, local_head.is_some()));
    }
    if lease.grant() != *grant {
        return Err(conflict("stale_writer"));
    }
    match &lease.phase {
        Phase::Ready => {
            // A stage-only swap has no registry gate. Only the authenticated
            // stage may attest to its installed head and terminal receipt.
            if let (Some(head), Receipt::Abort { stage, operation, head: prior, .. }) =
                (local_head, receipt)
            {
                // The authenticated terminal stage transaction already freed
                // its opening. A late index credit must not promote another op.
                if head != prior
                    || !receipt.matches(grant)
                    || sql
                        .query(
                            "UPDATE v2_writer_work SET pending=?2,head=?3,receipt=?4
                     WHERE stage=?1 AND decision_head IS NULL AND reservations=0
                     AND (pending IS NULL OR (pending=?2 AND (receipt IS NULL OR receipt=?4)))
                     RETURNING 1",
                            &[
                                Value::text(stage),
                                Value::text(operation),
                                Value::text(head),
                                storage::encode(receipt)?,
                            ],
                        )?
                        .is_empty()
                {
                    return Err(conflict("incomplete"));
                }
            } else if let Some(head) = local_head
                && storage::snapshot(sql, &grant.fence.stage)?.receipt.as_ref() != Some(receipt)
            {
                let Receipt::Publication { operation, stage, .. } = receipt else {
                    return Err(conflict("incomplete"));
                };
                if !receipt.matches(grant) {
                    return Err(conflict("incomplete"));
                }
                super::capacity::require_admitted(sql, grant, operation)?;
                if sql
                    .query(
                        "UPDATE v2_writer_work SET pending=?2,head=?3,receipt=?4
                     WHERE stage=?1 AND decision_head IS NULL
                     AND (pending IS NULL OR (pending=?2 AND (receipt IS NULL OR receipt=?4)))
                     RETURNING 1",
                        &[
                            Value::text(stage),
                            Value::text(operation),
                            Value::text(head),
                            storage::encode(receipt)?,
                        ],
                    )?
                    .is_empty()
                {
                    return Err(conflict("incomplete"));
                }
            } else {
                storage::terminal(sql, grant, receipt)?;
            }
            lease.phase = Phase::Promoting(receipt.clone());
            storage::save(sql, &lease)?;
        }
        Phase::Promoting(saved) if saved == receipt => {}
        _ => return Err(conflict("incomplete")),
    }
    Ok(send(
        Some(&resolved.binding.locator),
        Action::Activate {
            grant: lease.grant().promote(),
            receipt: Some(receipt.clone()),
            terminal: local_head.is_some(),
        },
    ))
}

fn finish(sql: &impl Sql, lease: &Lease, response: Response) -> Result<Response> {
    storage::save(sql, lease)?;
    sql.exec(
        "UPDATE v2_writer_requests SET response=?3
         WHERE stage=?1 AND generation=?2 AND response IS NULL",
        &[
            Value::text(&lease.fence.stage),
            Value::int(lease.fence.writer_generation),
            Value::Blob(response.body.clone()),
        ],
    )?;
    Ok(response)
}

pub(super) fn confirm(
    sql: &impl Sql,
    grant: &Grant,
    receipt: Option<&Receipt>,
    terminal: bool,
    now: u64,
) -> Result<Response> {
    let mut lease = storage::required(sql, &grant.fence.stage)?;
    if lease.fence != grant.fence || lease.token != grant.token {
        return Err(conflict("stale_writer"));
    }
    current(sql, &lease.fence)?;
    live(lease.fence.expires_ms, now)?;
    if let Some(receipt) = receipt {
        match &lease.phase {
            Phase::Ready if lease.grant() == *grant && lease.promoted.as_ref() == Some(receipt) => {
            }
            Phase::Promoting(saved) if saved == receipt && lease.grant().promote() == *grant => {
                storage::activate(sql, &mut lease, receipt)?;
                lease.phase = Phase::Ready;
                storage::save(sql, &lease)?;
            }
            _ => return Err(conflict("ack_mismatch")),
        }
        return Ok(promoted(grant, receipt, terminal));
    }
    match &lease.phase {
        Phase::Ready if lease.grant() == *grant => return Ok(result(grant)),
        Phase::Activating(_) | Phase::Renewing { .. } if lease.grant() == *grant => {}
        _ => return Err(conflict("ack_mismatch")),
    }
    lease.phase = Phase::Ready;
    finish(sql, &lease, result(grant))
}

pub(super) fn closed(sql: &impl Sql, fence: &Fence) -> Result<Response> {
    let mut lease = storage::required(sql, &fence.stage)?;
    if lease.fence != *fence || !matches!(lease.phase, Phase::Closing | Phase::Closed) {
        return Err(conflict("stale_writer"));
    }
    let response =
        Response::json(200, &json!({"mode":"closed","writer_generation":fence.writer_generation}));
    if lease.phase == Phase::Closed {
        return Ok(response);
    }
    lease.phase = Phase::Closed;
    finish(sql, &lease, response)
}
