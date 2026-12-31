//! Registry and stage messages are separate transactions. Only `begin` accepts HTTP input.
//! A 202 is a private continuation, never a response to send to the public caller.

mod abort;
mod capacity;
mod checkpoint;
mod claim;
mod dirty;
mod journal;
mod obligations;
mod operation;
mod publication;
mod read_pin;
pub mod reclaim;
mod recovery;
mod resolution;
mod shadow;
mod verify;
mod work;
pub use work::{Routed, routed};
mod registry;
mod stage;
mod storage;

use super::inventory::{Failure, Resolved, resolve_current};
use crate::http::{Method, Request, Response};
use crate::sql::{Sql, SqlError};
use serde::{Deserialize, Serialize};
use serde_json::json;

pub use storage::membership_available;

const MAX: u64 = 9_007_199_254_740_991;
type Result<T, E = Failure> = std::result::Result<T, E>;
type Reply = std::result::Result<Response, SqlError>;

fn refuse(status: u16, code: &str) -> Failure {
    Failure::Refused(Response::json(status, &json!({"error":code})))
}

fn conflict(code: &str) -> Failure {
    refuse(409, code)
}

fn bad_request() -> Failure {
    refuse(400, "bad_request")
}

fn next(counter: u64) -> Result<u64> {
    if counter >= MAX {
        return Err(conflict("counter_exhausted"));
    }
    Ok(counter + 1)
}

fn live(expires_ms: u64, now: u64) -> Result<()> {
    if expires_ms <= now {
        return Err(conflict("lease_lost"));
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Fence {
    pub binding_generation: u64,
    pub expires_ms: u64,
    pub graph_generation: u64,
    pub holder: String,
    pub membership_generation: u64,
    pub nonce: String,
    pub stage: String,
    pub store: String,
    pub writer_generation: u64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Active,
    RecoveryOnly,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Grant {
    #[serde(flatten)]
    pub fence: Fence,
    pub mode: Mode,
    pub operation: Option<String>,
    pub token: u64,
}

impl Grant {
    fn promote(&self) -> Self {
        Self { mode: Mode::Active, operation: None, ..self.clone() }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Snapshot {
    head: String,
    ownership_epoch: u64,
    pending: Option<String>,
    receipt: Option<Receipt>,
}

/// Only terminal publication and abort records can settle a recovery grant.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged, deny_unknown_fields)]
pub enum Receipt {
    Publication { manifest: String, operation: String, revision: u64, stage: String },
    Abort { head: String, operation: String, phase: Aborted, stage: String },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Aborted {
    Aborted,
}

impl Receipt {
    fn matches(&self, grant: &Grant) -> bool {
        match self {
            Self::Publication { stage, operation, .. } | Self::Abort { stage, operation, .. } => {
                stage == &grant.fence.stage && grant.operation.as_ref() == Some(operation)
            }
        }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
enum Phase {
    Fencing,
    Bound,
    Activating(Snapshot),
    Renewing { previous_expiry: u64 },
    Promoting(Receipt),
    Ready,
    Closing,
    Closed,
}

#[derive(Debug, Serialize, Deserialize)]
struct Lease {
    fence: Fence,
    token: u64,
    operation: Option<String>,
    promoted: Option<Receipt>,
    phase: Phase,
}

impl Lease {
    fn grant(&self) -> Grant {
        Grant {
            fence: self.fence.clone(),
            mode: if self.operation.is_some() { Mode::RecoveryOnly } else { Mode::Active },
            operation: self.operation.clone(),
            token: self.token,
        }
    }

    // A lost resume reply may leave the client holding the recovery grant.
    // This exception permits only the terminal exchange, not ordinary work.
    fn resuming(&self, grant: &Grant) -> bool {
        grant.mode == Mode::RecoveryOnly
            && self.fence == grant.fence
            && self.token == grant.token
            && match &self.phase {
                Phase::Promoting(receipt) => receipt.matches(grant),
                Phase::Ready => self.promoted.as_ref().is_some_and(|r| r.matches(grant)),
                _ => false,
            }
    }

    fn check(&self, grant: &Grant, now: u64) -> Result<()> {
        self.check_deadline(grant, now, "lease_lost")
    }

    fn check_deadline(&self, grant: &Grant, now: u64, expired: &str) -> Result<()> {
        if self.fence.writer_generation != grant.fence.writer_generation {
            return Err(conflict("stale_writer"));
        }
        if matches!(self.phase, Phase::Renewing { .. }) {
            return Err(conflict("renewal_incomplete"));
        }
        if self.phase != Phase::Ready {
            return Err(conflict("incomplete"));
        }
        if self.grant() != *grant {
            return Err(conflict("grant_mismatch"));
        }
        if self.fence.expires_ms <= now {
            return Err(conflict(expired));
        }
        Ok(())
    }
}

/// An authenticated object-to-object message. `None` routes to the registry.
#[derive(Debug, Serialize, Deserialize)]
pub struct Rpc {
    pub locator: Option<String>,
    action: Action,
}

#[derive(Debug, Serialize, Deserialize)]
enum Action {
    Reader(read_pin::Message),
    Checked { resume_only: bool, owners: claim::existing::Owners },
    Work(work::Work),
    Result { stage: String, store: String, operation: String },
    Publication { grant: Grant, operation: String, step: publication::Step },
    Abort { grant: Grant, operation: String, proof: Option<abort::Proof> },
    ReleaseCapacity { grant: Grant, release: capacity::release::Release },
    Claim { grant: Grant, claim: claim::Claim },
    Replace { grant: Grant, proposal: claim::copy::Proposal },
    ReleaseInstance { grant: Grant, receipt: resolution::Release },
    Retire { grant: Grant, claim: claim::unused::Unused },
    Retired { grant: Grant, claim: claim::unused::Unused },
    Capacity { grant: Grant, message: capacity::Message },
    Bind(Fence),
    Admit { fence: Fence, token: u64, snapshot: Snapshot },
    Activate { grant: Grant, receipt: Option<Receipt>, terminal: bool },
    ExtendLease { eligible: Grant, previous_expiry: u64 },
    Promote { grant: Grant, receipt: Receipt, local_head: Option<String> },
    Confirm { grant: Grant, receipt: Option<Receipt>, terminal: bool },
    Close(Fence),
    Closed(Fence),
}

fn send(locator: Option<&str>, action: Action) -> Response {
    Response::json(202, &Rpc { locator: locator.map(str::to_owned), action })
}

fn route(req: &Request) -> Option<(&str, &str)> {
    let (stage, action) = req.path.strip_prefix("/v2/stages/")?.split_once('/')?;
    (req.method == Method::Post
        && matches!(action, "lease" | "lease/renew" | "lease/release" | "lease/break"))
    .then_some((stage, action))
}

pub fn matches(req: &Request) -> bool {
    route(req).is_some() || publication::route(req).is_some() || read_pin::route(req).is_some()
}

/// Start or resume a public lease request inside the registry transaction.
pub fn begin(sql: &impl Sql, req: &Request, now_ms: u64) -> Reply {
    if let Some((stage, path)) = read_pin::route(req) {
        return read_pin::begin(sql, stage, path, req).or_else(Failure::into_response);
    }
    if let Some((stage, op)) = publication::route(req) {
        return publication::status(sql, stage, op).or_else(Failure::into_response);
    }
    registry::begin(sql, req, now_ms).or_else(Failure::into_response)
}

fn check_writer(sql: &impl Sql, grant: &Grant, locator: Option<&str>, now: u64) -> Result<()> {
    match locator {
        Some(name) => storage::stage(sql, name, &grant.fence.stage, &grant.fence.store)?,
        None => {
            current(sql, &grant.fence)?;
        }
    }
    storage::required(sql, &grant.fence.stage)?.check(grant, now)
}

fn authorize_step(
    sql: &impl Sql,
    grant: &Grant,
    locator: Option<&str>,
    operation: &str,
    now: u64,
) -> Result<()> {
    check_writer(sql, grant, locator, now)?;
    check_operation(grant, operation)
}

fn check_operation(grant: &Grant, operation: &str) -> Result<()> {
    if grant.mode == Mode::RecoveryOnly && grant.operation.as_deref() != Some(operation) {
        return Err(conflict("recovery_only"));
    }
    Ok(())
}

pub(crate) fn stage_route(req: &Request) -> bool {
    work::route(req).is_some()
}

pub(super) fn check_route(sql: &impl Sql, req: &Request, now_ms: u64) -> Reply {
    work::check(sql, req, now_ms).or_else(Failure::into_response)
}

pub(super) use work::CHECK;

/// Run one private acknowledgement in the receiving object's transaction.
pub fn participant(sql: &impl Sql, rpc: &Rpc, now_ms: u64) -> Reply {
    match (&rpc.locator, &rpc.action) {
        (locator, Action::Reader(message)) => {
            read_pin::step(sql, locator.as_deref(), message, now_ms)
        }
        (Some(locator), Action::Work(work)) => work::stage(sql, locator, work, now_ms),
        (Some(locator), Action::Result { stage, store, operation }) => {
            publication::report(sql, locator, stage, store, operation)
        }
        (locator, Action::Publication { grant, operation, step }) => {
            authorize_step(sql, grant, locator.as_deref(), operation, now_ms).and_then(|()| {
                publication::participant(sql, grant, operation, locator.is_some(), step)
            })
        }
        (locator, Action::Abort { grant, operation, proof }) => {
            authorize_step(sql, grant, locator.as_deref(), operation, now_ms).and_then(|()| {
                abort::participant(sql, grant, operation, proof.as_ref(), locator.is_some())
            })
        }
        (locator, Action::ReleaseCapacity { grant, release }) => {
            authorize_step(sql, grant, locator.as_deref(), &release.operation, now_ms)
                .and_then(|()| capacity::release::apply(sql, grant, release, locator.is_some()))
        }
        (locator, Action::Capacity { grant, message }) => {
            authorize_step(sql, grant, locator.as_deref(), message.operation(), now_ms)
                .and_then(|()| capacity::participant(sql, grant, locator.as_deref(), message))
        }
        (None, Action::Retire { grant, claim }) => {
            authorize_step(sql, grant, None, &claim.operation, now_ms)
                .and_then(|()| claim::unused::retire(sql, grant, claim))
        }
        (Some(locator), Action::Retired { grant, claim }) => {
            authorize_step(sql, grant, Some(locator), &claim.operation, now_ms)
                .and_then(|()| claim::unused::confirm(sql, grant, claim))
        }
        (locator, Action::ReleaseInstance { grant, receipt }) => {
            // Authenticate the scoped writer before comparing the registry's
            // operation with the stage's durable pending receipt.
            let op = grant.operation.as_deref().unwrap_or(&receipt.operation);
            authorize_step(sql, grant, locator.as_deref(), op, now_ms)
                .and_then(|()| resolution::participant(sql, grant, locator.is_some(), receipt))
        }
        (locator, Action::Replace { grant, proposal }) => {
            authorize_step(sql, grant, locator.as_deref(), &proposal.operation, now_ms)
                .and_then(|()| claim::copy::participant(sql, grant, locator.is_some(), proposal))
        }
        (locator, Action::Claim { grant, claim }) => {
            check_writer(sql, grant, locator.as_deref(), now_ms).and_then(|()| {
                if locator.is_none() {
                    publication::open_gate(sql, &grant.fence.stage)?;
                }
                check_operation(grant, &claim.operation)?;
                claim::participant(sql, grant, locator.as_deref(), claim)
            })
        }
        (Some(locator), Action::Bind(fence)) => stage::bind(sql, locator, fence, now_ms),
        (None, Action::Admit { fence, token, snapshot }) => {
            registry::admit(sql, fence, *token, snapshot, now_ms)
        }
        (Some(locator), Action::Activate { grant, receipt, terminal }) => {
            stage::activate(sql, locator, grant, receipt.as_ref(), *terminal, now_ms)
        }
        (Some(locator), Action::ExtendLease { eligible, previous_expiry }) => {
            stage::extend(sql, locator, eligible, *previous_expiry, now_ms)
        }
        (None, Action::Promote { grant, receipt, local_head }) => {
            registry::promote(sql, grant, receipt, local_head.as_deref(), now_ms)
        }
        (None, Action::Confirm { grant, receipt, terminal }) => {
            registry::confirm(sql, grant, receipt.as_ref(), *terminal, now_ms)
        }
        (Some(locator), Action::Close(fence)) => stage::close(sql, locator, fence),
        (None, Action::Closed(fence)) => registry::closed(sql, fence),
        _ => Err(bad_request()),
    }
    .or_else(Failure::into_response)
}

/// Trusted registry entry point after the stage reports a terminal receipt.
/// The returned activation still needs stage acceptance and registry confirmation.
pub fn promote(sql: &impl Sql, grant: &Grant, receipt: &Receipt, now_ms: u64) -> Reply {
    registry::promote(sql, grant, receipt, None, now_ms).or_else(Failure::into_response)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Authority {
    Registry,
    Stage,
}

/// Check in the same transaction as the protected mutation, at each authority.
/// Pass `Some(id)` only for recovery of that operation, never for new work.
pub fn authorize(
    sql: &impl Sql,
    authority: Authority,
    grant: &Grant,
    recovery: Option<&str>,
    now_ms: u64,
) -> Reply {
    let check = || -> Result<Response> {
        if authority == Authority::Registry {
            current(sql, &grant.fence)?;
        }
        let lease = storage::required(sql, &grant.fence.stage)?;
        lease.check(grant, now_ms)?;
        if grant.mode == Mode::RecoveryOnly && recovery != grant.operation.as_deref() {
            return Err(conflict("recovery_only"));
        }
        Ok(Response::empty())
    };
    check().or_else(Failure::into_response)
}

fn current(sql: &impl Sql, fence: &Fence) -> Result<Resolved> {
    let resolved = resolve_current(sql, &fence.stage, Some(fence.membership_generation))?;
    if resolved.binding.store != fence.store {
        return Err(conflict("store_mismatch"));
    }
    if resolved.binding.binding_generation != fence.binding_generation {
        return Err(conflict("stale_binding"));
    }
    if storage::graph(sql)? != fence.graph_generation {
        return Err(conflict("stale_graph"));
    }
    Ok(resolved)
}
