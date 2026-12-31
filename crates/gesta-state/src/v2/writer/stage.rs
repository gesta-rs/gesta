use super::{
    Action, Fence, Grant, Lease, Phase, Receipt, Result, conflict, live, next, send, storage,
};
use crate::http::Response;
use crate::sql::Sql;

fn existing(sql: &impl Sql, locator: &str, fence: &Fence) -> Result<Option<Lease>> {
    storage::stage(sql, locator, &fence.stage, &fence.store)?;
    let lease = storage::load(sql, &fence.stage)?;
    if let Some(prior) = &lease
        && (prior.fence.writer_generation > fence.writer_generation
            || prior.fence.membership_generation > fence.membership_generation
            || prior.fence.graph_generation > fence.graph_generation
            || prior.fence.binding_generation > fence.binding_generation)
    {
        return Err(conflict("stale_writer"));
    }
    Ok(lease)
}

pub(super) fn bind(sql: &impl Sql, locator: &str, fence: &Fence, now: u64) -> Result<Response> {
    let prior = existing(sql, locator, fence)?;
    live(fence.expires_ms, now)?;
    let token = match &prior {
        Some(old) if old.fence.writer_generation == fence.writer_generation => {
            if old.fence != *fence || old.phase == Phase::Closed {
                return Err(conflict("stale_writer"));
            }
            let snapshot = storage::binding(sql)?;
            return Ok(send(
                None,
                Action::Admit { fence: fence.clone(), token: old.token, snapshot },
            ));
        }
        Some(old) => next(old.token)?,
        None => {
            storage::initialize_work(sql, &fence.stage)?;
            1
        }
    };
    let snapshot = storage::snapshot(sql, &fence.stage)?;
    let lease = Lease {
        fence: fence.clone(),
        token,
        operation: snapshot.pending.clone(),
        promoted: None,
        phase: Phase::Bound,
    };
    storage::save_binding(sql, &snapshot)?;
    storage::save(sql, &lease)?;
    Ok(send(None, Action::Admit { fence: fence.clone(), token, snapshot }))
}

pub(super) fn activate(
    sql: &impl Sql,
    locator: &str,
    grant: &Grant,
    receipt: Option<&Receipt>,
    terminal: bool,
    now: u64,
) -> Result<Response> {
    let mut lease =
        existing(sql, locator, &grant.fence)?.ok_or_else(|| conflict("stale_writer"))?;
    if lease.fence != grant.fence || lease.token != grant.token {
        return Err(conflict("stale_writer"));
    }
    live(lease.fence.expires_ms, now)?;
    match (&lease.phase, receipt) {
        (Phase::Ready, _) if lease.grant() == *grant && lease.promoted.as_ref() == receipt => {}
        (Phase::Bound, None) if lease.grant() == *grant => {
            if let Some(op) = &grant.operation {
                super::operation::takeover(sql, &grant.fence.stage, op)?;
            }
            lease.phase = Phase::Ready;
            storage::save(sql, &lease)?;
        }
        (Phase::Ready, Some(receipt)) if lease.grant().promote() == *grant => {
            storage::activate(sql, &mut lease, receipt)?;
            storage::save(sql, &lease)?;
        }
        _ => return Err(conflict("grant_mismatch")),
    }
    Ok(send(None, Action::Confirm { grant: grant.clone(), receipt: receipt.cloned(), terminal }))
}

pub(super) fn extend(
    sql: &impl Sql,
    locator: &str,
    eligible: &Grant,
    previous_expiry: u64,
    now: u64,
) -> Result<Response> {
    let mut lease =
        existing(sql, locator, &eligible.fence)?.ok_or_else(|| conflict("stale_writer"))?;
    if lease.grant() != *eligible {
        let mut prior = eligible.clone();
        prior.fence.expires_ms = previous_expiry;
        lease.check(&prior, now)?;
        if eligible.fence.expires_ms <= previous_expiry {
            return Err(conflict("grant_mismatch"));
        }
        lease.fence.expires_ms = eligible.fence.expires_ms;
        storage::save(sql, &lease)?;
    } else {
        lease.check(eligible, now)?;
    }
    Ok(send(None, Action::Confirm { grant: eligible.clone(), receipt: None, terminal: false }))
}

pub(super) fn close(sql: &impl Sql, locator: &str, fence: &Fence) -> Result<Response> {
    let prior = existing(sql, locator, fence)?;
    let token = match prior {
        Some(old) if old.fence.writer_generation == fence.writer_generation => {
            if old.phase != Phase::Closed || old.fence != *fence {
                return Err(conflict("stale_writer"));
            }
            return Ok(send(None, Action::Closed(fence.clone())));
        }
        Some(old) => old.token,
        None => {
            storage::initialize_work(sql, &fence.stage)?;
            0
        }
    };
    storage::save(
        sql,
        &Lease {
            fence: fence.clone(),
            token,
            operation: None,
            promoted: None,
            phase: Phase::Closed,
        },
    )?;
    Ok(send(None, Action::Closed(fence.clone())))
}
