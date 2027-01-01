//! The stage owns staging bytes and the frozen plan. The registry owns the shared
//! index pool. A 202 continues the protocol only after the local transaction commits.
mod ledger;
mod plan;
pub(super) mod release;

use super::*;
use serde_json::Value as Json;

// Logical limits for the isolated SQL store, not estimates of SQLite file size.
// Hold two 64 KiB metadata pages outside the upload budget and one emergency slot.
const PAGE: u64 = 65_536;
const STAGE_LIMIT: u64 = 16 * 1024 * 1024;
const INDEX_LIMIT: u64 = 64 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    cache: u64,
    shadow: u64,
    frontier: u64,
    receipts: u64,
    overhead: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Bounds {
    engine_bytes: u64,
    emergency_bytes: u64,
    provider_outcomes: u64,
    recovery_locators: u64,
    index: Index,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reservation {
    id: String,
    emergency_bytes: u64,
    stage_bytes: u64,
    index_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Quote {
    bounds: Bounds,
    reservation: Reservation,
}

fn sum(bytes: [u64; 5]) -> Result<u64> {
    bytes.into_iter().try_fold(0u64, |total, value| {
        total.checked_add(value).filter(|n| *n <= MAX).ok_or_else(|| conflict("overflow"))
    })
}

impl Quote {
    fn validate(&self) -> Result<()> {
        let b = &self.bounds;
        let i = &b.index;
        let r = &self.reservation;
        let stage = sum([
            b.engine_bytes,
            b.emergency_bytes,
            b.provider_outcomes,
            b.recovery_locators,
            2 * PAGE,
        ])?;
        let index = sum([i.cache, i.shadow, i.frontier, i.receipts, i.overhead])?;
        if r.stage_bytes != stage
            || r.index_bytes != index
            || r.emergency_bytes != b.emergency_bytes
        {
            return Err(conflict("invalid_quote"));
        }
        if b.emergency_bytes == 0 {
            return Err(conflict("invalid_quote"));
        }
        if b.emergency_bytes < 4096 {
            return Err(conflict("underquoted"));
        }
        Ok(())
    }

    fn check_bounds(&self, resources: u64) -> Result<()> {
        // Isolated index policy: a single cache page with 32 framed slots,
        // three shadow slots and a receipt per resource, plus fixed work areas.
        const SLOT: u64 = PAGE / 32;
        let slots = resources
            .checked_mul(SLOT)
            .filter(|n| *n <= MAX)
            .ok_or_else(|| conflict("overflow"))?;
        let shadow = slots * 3;
        let cache = slots.min(PAGE);
        sum([cache, shadow, PAGE / 8, slots, PAGE / 4])?;
        let i = &self.bounds.index;
        if i.cache < cache
            || i.shadow < shadow
            || i.frontier < PAGE / 8
            || i.receipts < slots
            || i.overhead < PAGE / 4
            || (resources != 0
                && (self.bounds.provider_outcomes == 0 || self.bounds.recovery_locators == 0))
        {
            return Err(conflict("underquoted"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Summary {
    stage: String,
    operation: String,
    capacity: String,
    plan_root: Option<String>,
    resources: u64,
}

impl Summary {
    fn receipt(&self) -> Result<String> {
        Ok(crate::v2::objects::digest(&serde_json::to_vec(self).map_err(|_| ledger::corrupt())?))
    }

    fn reserved(&self) -> Response {
        #[derive(Serialize)]
        struct Receipt<'a> {
            #[serde(flatten)]
            summary: &'a Summary,
            phase: &'static str,
        }
        Response::json(200, &Receipt { summary: self, phase: "reserved" })
    }
}

// The private sender supplies the registry receipt separately from the proposed
// summary. The digest binds the two; only the trusted transport authenticates it.
#[derive(Debug, Serialize, Deserialize)]
pub(super) enum Message {
    Charge { operation: String, quote: Quote },
    Confirm { operation: String, quote: Option<Quote> },
    Admit(Summary),
    ConfirmBounds { summary: Summary, receipt: Option<String> },
}

impl Message {
    pub(super) fn operation(&self) -> &str {
        match self {
            Self::Charge { operation, .. } | Self::Confirm { operation, .. } => operation,
            Self::Admit(s) | Self::ConfirmBounds { summary: s, .. } => &s.operation,
        }
    }
}

fn forward(grant: &Grant, locator: Option<&str>, message: Message) -> Response {
    send(locator, Action::Capacity { grant: grant.clone(), message })
}

fn check_id(actual: &str, expected: &str) -> Result<()> {
    if actual != expected {
        return Err(conflict("reservation_mismatch"));
    }
    Ok(())
}

fn live_header(sql: &impl Sql, grant: &Grant, operation: &str) -> Result<Json> {
    let header = operation::load(sql, grant, operation)?;
    match header.get("phase").and_then(Json::as_str) {
        Some("releasing" | "released" | "aborting" | "aborted" | "published") => {
            Err(conflict("released"))
        }
        _ => Ok(header),
    }
}

pub(super) fn handle(sql: &impl Sql, grant: &Grant, path: &str, body: &Json) -> Result<Response> {
    let fields = body.as_object().ok_or_else(bad_request)?.len();
    let text = |name: &str| body[name].as_str().ok_or_else(bad_request);
    let operation = text("operation")?;
    let mut header = live_header(sql, grant, operation)?;
    ledger::schema(sql)?;
    let debit = ledger::load(sql, grant, operation)?;
    let quote = match path {
        "capacity/begin" | "capacity/reserve" => {
            let begin = path == "capacity/begin";
            if fields != if begin { 5 } else { 4 } {
                return Err(bad_request());
            }
            let quote = Quote {
                bounds: Bounds::deserialize(&body["bounds"]).map_err(|_| bad_request())?,
                reservation: Reservation::deserialize(&body["reservation"])
                    .map_err(|_| bad_request())?,
            };
            let r = &quote.reservation;
            if begin {
                check_id(text("id")?, &r.id)?;
            }
            if let Some(existing) = debit {
                existing.matches(&quote)?;
            } else {
                if grant.mode == Mode::RecoveryOnly {
                    return Err(conflict("recovery_only"));
                }
                if header.get("phase").and_then(Json::as_str) != Some("opening")
                    || header.get("requested_capacity").and_then(Json::as_str)
                        != Some(r.id.as_str())
                {
                    return Err(conflict("reservation_mismatch"));
                }
                ledger::debit(sql, grant, operation, &quote, Authority::Stage)?;
            }
            if begin {
                return Ok(Response::json(
                    200,
                    &json!({"id":r.id, "operation":operation,
                    "stage":grant.fence.stage,"phase":"stage_charged",
                    "stage_bytes":r.stage_bytes,"index_bytes":r.index_bytes}),
                ));
            }
            quote
        }
        "capacity/resume" if fields == 3 => {
            let quote = debit.ok_or_else(|| conflict("missing_charge"))?.quote;
            check_id(text("id")?, &quote.reservation.id)?;
            quote
        }
        "freeze-plan" | "admit-bounds" if fields == 4 => {
            let debit = debit.ok_or_else(|| conflict("missing_charge"))?;
            let id = text("capacity")?;
            check_id(id, &debit.quote.reservation.id)?;
            if header.pointer("/capacity/id").and_then(Json::as_str) != Some(id) {
                return Err(conflict("missing_charge"));
            }
            let root = match body.get("plan_root") {
                Some(Json::Null) => None,
                Some(Json::String(root))
                    if root.len() == 64
                        && root.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) =>
                {
                    Some(root.as_str())
                }
                _ => return Err(bad_request()),
            };
            if let Some(summary) = debit.summary {
                if summary.plan_root.as_deref() != root {
                    return Err(conflict("stale_plan"));
                }
                if path == "admit-bounds" {
                    return Ok(if header.get("phase").and_then(Json::as_str) == Some("frozen") {
                        forward(grant, None, Message::Admit(summary))
                    } else {
                        summary.reserved()
                    });
                }
            } else {
                if path != "freeze-plan"
                    || header.get("phase").and_then(Json::as_str) != Some("ready")
                {
                    return Err(conflict("incomplete"));
                }
                if grant.mode == Mode::RecoveryOnly {
                    return Err(conflict("recovery_only"));
                }
                let stage = &grant.fence.stage;
                let resources = plan::count(sql, stage, operation, root)?;
                let summary = Summary {
                    stage: stage.clone(),
                    operation: operation.into(),
                    capacity: id.into(),
                    plan_root: root.map(str::to_owned),
                    resources,
                };
                let fields = header.as_object_mut().ok_or_else(ledger::corrupt)?;
                fields.insert("plan_root".into(), json!(root));
                fields.insert("phase".into(), json!("frozen"));
                operation::save(sql, &header)?;
                ledger::pin(sql, grant, &summary)?;
            }
            return Ok(Response::json(200, &json!({"phase":"frozen","plan_root":root})));
        }
        _ => return Err(bad_request()),
    };
    if header.get("capacity") == Some(&Json::Null) {
        Ok(forward(grant, None, Message::Charge { operation: operation.into(), quote }))
    } else {
        Ok(Response::json(200, &quote.reservation))
    }
}

pub(super) fn participant(
    sql: &impl Sql,
    grant: &Grant,
    locator: Option<&str>,
    message: &Message,
) -> Result<Response> {
    let operation = message.operation();
    ledger::schema(sql)?;
    if release::released(sql, grant, operation)? {
        return Err(conflict("released"));
    }
    let debit = ledger::load(sql, grant, operation)?;
    match (locator, message) {
        (None, Message::Charge { quote, .. }) => {
            let binding = current(sql, &grant.fence)?.binding;
            let quote = if let Some(debit) = debit {
                debit.matches(quote)?;
                debit.quote
            } else {
                ledger::debit(sql, grant, operation, quote, Authority::Registry)?;
                quote.clone()
            };
            Ok(forward(
                grant,
                Some(&binding.locator),
                Message::Confirm { operation: operation.into(), quote: Some(quote) },
            ))
        }
        (Some(_), Message::Confirm { quote, .. }) => {
            let quote = quote.as_ref().ok_or_else(|| conflict("missing_charge"))?;
            let mut header = live_header(sql, grant, operation)?;
            debit.ok_or_else(|| conflict("missing_charge"))?.matches(quote)?;
            if header.get("phase").and_then(Json::as_str) == Some("opening") {
                if header.get("requested_capacity").and_then(Json::as_str)
                    != Some(quote.reservation.id.as_str())
                {
                    return Err(conflict("reservation_mismatch"));
                }
                let fields = header.as_object_mut().ok_or_else(ledger::corrupt)?;
                fields.insert("capacity".into(), json!(quote.reservation));
                fields.insert("phase".into(), json!("ready"));
                fields.remove("requested_capacity");
                fields.remove("opening_bytes");
                operation::save(sql, &header)?;
            }
            Ok(Response::json(200, &quote.reservation))
        }
        (None, Message::Admit(summary)) => {
            let binding = current(sql, &grant.fence)?.binding;
            let debit = debit.ok_or_else(|| conflict("missing_charge"))?;
            debit.check_summary(grant, summary)?;
            let summary = if let Some(admitted) = debit.summary {
                admitted
            } else {
                debit.quote.check_bounds(summary.resources)?;
                ledger::pin(sql, grant, summary)?;
                summary.clone()
            };
            let receipt = summary.receipt()?;
            Ok(forward(
                grant,
                Some(&binding.locator),
                Message::ConfirmBounds { summary, receipt: Some(receipt) },
            ))
        }
        (Some(_), Message::ConfirmBounds { summary, receipt }) => {
            let receipt = receipt.as_ref().ok_or_else(|| conflict("incomplete"))?;
            if &summary.receipt()? != receipt {
                return Err(conflict("ack_mismatch"));
            }
            let mut header = live_header(sql, grant, operation)?;
            let debit = debit.ok_or_else(|| conflict("missing_charge"))?;
            debit.check_summary(grant, summary)?;
            if debit.summary.is_none() {
                return Err(conflict("incomplete"));
            }
            if header.get("phase").and_then(Json::as_str) == Some("frozen") {
                *header.get_mut("phase").ok_or_else(ledger::corrupt)? = json!("reserved");
                operation::save(sql, &header)?;
            }
            Ok(summary.reserved())
        }
        _ => Err(bad_request()),
    }
}

pub(super) use ledger::charge_upload;

pub(super) fn journal_limit(sql: &impl Sql, grant: &Grant, op: &str) -> Result<u64> {
    let debit = ledger::load(sql, grant, op)?.ok_or_else(|| conflict("missing_charge"))?;
    Ok(debit.quote.bounds.provider_outcomes)
}

/// Return the membership pinned before plan freeze, not the successor's
/// current membership. A recovery-only writer can finish a partial charge
/// but cannot freeze a plan, so that charge cannot authorize a decision.
pub(super) fn require_admitted(sql: &impl Sql, grant: &Grant, op: &str) -> Result<u64> {
    if release::released(sql, grant, op)? {
        return Err(conflict("released"));
    }
    let debit = ledger::load(sql, grant, op)?.ok_or_else(|| conflict("missing_charge"))?;
    let summary = debit.summary.as_ref().ok_or_else(|| conflict("bounds_pending"))?;
    debit.check_summary(grant, summary)?;
    let membership = debit.membership_generation;
    if membership == 0
        || membership > grant.fence.membership_generation
        || (membership != grant.fence.membership_generation
            && (grant.mode != Mode::RecoveryOnly || grant.operation.as_deref() != Some(op)))
    {
        return Err(conflict("stale_membership"));
    }
    Ok(membership)
}
