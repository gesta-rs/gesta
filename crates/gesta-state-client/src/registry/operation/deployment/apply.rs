use super::*;
use gesta_iac::{
    dispatch::{
        self, JournalEntry, Obligation, ObligationEntry, ObligationReason as Reason,
        ObligationUpdate, ReleaseState, Snapshot,
    },
    identity::{DispatchId, ResourceId},
    record::RecordKey,
    registered::{Calls, RemoteStep},
};
use std::collections::{BTreeMap, BTreeSet};

pub(super) type Journals = BTreeMap<DispatchId, Snapshot>;

impl Operation<'_> {
    async fn charged(&self, d: &Deployment<'_>) -> Result<ChargedHeader, Error> {
        let Header::Charged(h) = self.recover_header(request()?).await? else {
            return Err(Error::NotAdmitted);
        };
        if d.opening() != self.open
            || h.capacity != d.reservation()
            || h.plan_root.as_deref() != d.batch().approvals().plan().root()
            || h.ownership_epoch != d.batch().predecessor().ownership_epoch
        {
            return Err(Error::InvalidObject);
        }
        Ok(h)
    }

    async fn reserve_calls(
        &self,
        d: &Deployment<'_>,
        calls: &Calls<'_>,
        h: &ChargedHeader,
    ) -> Result<Dirty, Error> {
        let approvals = d.batch().approvals();
        let mut members = BTreeSet::new();
        let mut root = h.resolution_root.clone();
        let mut releases = BTreeMap::new();
        if root.is_some() {
            let mut after = None;
            loop {
                let page =
                    self.recover_resolutions(root.as_deref(), after, 256, request()?).await?;
                for r in page.releases {
                    releases.insert(r.dispatch, r);
                }
                after = page.next;
                if after.is_none() {
                    break;
                }
            }
        }
        for &id in approvals.order() {
            let step = calls.step(id).map_err(Refusal::Dispatch)?;
            if step.reduction.as_ref().is_none_or(|r| r.mode != "satisfied") {
                members.insert(step.resource);
            }
            if !matches!(step.action, "replace_create_first" | "create_replacement") {
                continue;
            }
            if let Some(saved) = releases.remove(&id) {
                let r = step.reduction.ok_or(Error::ResolutionConflict)?;
                if saved.instance != step.instance
                    || saved.resource != step.resource
                    || saved.intent != r.intent
                {
                    return Err(Error::ResolutionConflict);
                }
                if saved.state != ReleaseState::Confirmed {
                    self.resolve_release(&saved, request()?).await?;
                }
                continue;
            }
            // The first journal write follows all claims and reductions. A lost
            // provider reply puts even the original writer into recovery, where
            // opening a replacement reservation is no longer permitted.
            if h.journal_root.is_some() {
                if step.reduction.is_some() {
                    return Err(Error::ResolutionConflict);
                }
                continue;
            }
            self.reserve_replacement(
                step.owner.ok_or(Error::InvalidObject)?,
                step.instance,
                request()?,
            )
            .await?;
            if let Some(r) = step.reduction {
                let intent = approvals.intent(id).ok_or(Error::InvalidObject)?;
                let entry = PlanEntry {
                    key: id,
                    value: PlanValue {
                        resource: step.resource,
                        instance: step.instance,
                        requires: step.requires,
                        action: PlanAction::ReplaceCreateFirst,
                        intent: Version { length: intent.len() as u64, version: digest(intent) },
                    },
                };
                let receipt = self
                    .resolve_dispatch(
                        approvals.plan().root().ok_or(Error::InvalidObject)?,
                        &entry,
                        &r,
                        root.as_deref(),
                        request()?,
                    )
                    .await?;
                self.resolve_release(&receipt, request()?).await?;
                root = Some(receipt.resolution_root);
            }
        }
        if !releases.is_empty() {
            return Err(Error::ResolutionConflict);
        }
        let mut dirty = h.dirty.clone();
        let members: Vec<_> = members.into_iter().collect();
        let completed = dirty
            .generation
            .checked_sub(d.batch().predecessor().dirty.generation)
            .ok_or(Error::NotDirty)?;
        if completed > members.len().div_ceil(256) as u64
            || dispatch::dirty_root(members.iter().copied().take(completed as usize * 256))
                .map_err(Refusal::Dispatch)?
                != dirty.root
        {
            return Err(Error::NotDirty);
        }
        for (n, chunk) in members.chunks(256).enumerate().skip(completed as usize) {
            let next = dispatch::dirty_root(members.iter().copied().take(n * 256 + chunk.len()))
                .map_err(Refusal::Dispatch)?;
            dirty = self.mark_dirty(dirty.generation, chunk, next.as_deref(), request()?).await?;
        }
        Ok(dirty)
    }

    /// Execute an admitted batch. Re-entry observes admitted attempts and can
    /// start an unadmitted pending call. On `OutcomeUnknown` keep this deployment
    /// for recovery. Stage the returned candidate once and keep its manifest.
    pub async fn apply_deployment<'a>(
        &'a self,
        d: &'a Deployment<'_>,
        key: &'a RecordKey<'a>,
        read: &'a dyn Fn(&str) -> Result<Vec<u8>, dispatch::Error>,
    ) -> Result<gesta_iac::registered::Checkpoint<'a>, Error> {
        let h = self.charged(d).await?;
        if !matches!(h.phase, WorkPhase::Reserved | WorkPhase::Applying | WorkPhase::Recovering) {
            return Err(Error::NotAdmitted);
        }
        let calls = d.calls(key).map_err(|_| Error::InvalidObject)?;
        let mut journals = self.load_journals(d, &h, calls.predecessor()).await?;
        let dirty = self.reserve_calls(d, &calls, &h).await?;
        let batch = d.batch();
        let approvals = batch.approvals();
        let declarations: BTreeMap<_, _> =
            batch.declarations().iter().map(|row| (row.resource(), row)).collect();
        let mut unsettled = BTreeMap::new();
        let mut outstanding = BTreeMap::new();
        let mut proofs = BTreeMap::new();
        let mut deferred = false;
        // A previous writer may have sent independent calls out of plan order.
        // Settle those before consuming any remaining permits on takeover.
        let mut recovery_order;
        let mut order = approvals.order();
        if self.grant.mode == Mode::RecoveryOnly
            && journals
                .values()
                .any(|s| s.admitted && matches!(s.entry.outcome.as_str(), "pending" | "unknown"))
        {
            recovery_order = order.to_vec();
            recovery_order.sort_by_key(|id| !journals.get(id).is_some_and(|s| s.admitted));
            order = &recovery_order;
        }
        for &id in order {
            let step = calls.step(id).map_err(Refusal::Dispatch)?;
            if step.reduction.as_ref().is_some_and(|r| r.mode == "satisfied") {
                continue;
            }
            if !unsettled.is_empty() && step.requires.is_some() {
                let dependencies = calls.dependencies(id).map_err(Refusal::Dispatch)?;
                if let Some((dep, reason)) = dependencies
                    .iter()
                    .filter_map(|&dep| unsettled.get(&dep).map(|&reason| (dep, reason)))
                    .min_by_key(|(_, reason)| *reason != Reason::Failed)
                {
                    deferred |= reason != Reason::Failed;
                    if reason == Reason::Failed && Some(dep) != step.requires {
                        proofs.insert(id, (dep, dependencies));
                    }
                    unsettled.insert(id, reason);
                    outstanding.insert(
                        step.resource,
                        Obligation { dispatch: None, reason: Reason::Blocked },
                    );
                    continue;
                }
            }
            if step.action == "retain" {
                continue;
            }
            let target = if step.action == "create" {
                Target::Create(
                    batch.providers(),
                    declarations.get(&step.resource).ok_or(Error::InvalidObject)?,
                )
            } else {
                Target::Existing(batch)
            };
            let (stored, permit) = match journals.remove(&id) {
                Some(saved) if saved.admitted => (saved, None),
                Some(saved) => (saved, Some(Permit::Admit)),
                None => {
                    if self.grant.mode == Mode::RecoveryOnly
                        && step.action != "create_replacement"
                        && step.reduction.is_none()
                    {
                        return Err(Error::NotAdmitted);
                    }
                    (pending(d, id, &step, calls.predecessor())?, Some(Permit::Insert))
                }
            };
            let verified = calls
                .open(&stored.entry, &stored.frame, |dep| {
                    journals.get(&dep).map(|s| (&s.entry, s.frame.as_slice()))
                })
                .map_err(Refusal::Dispatch)?;
            let stored = if matches!(stored.entry.outcome.as_str(), "pending" | "unknown") {
                if self.grant.mode == Mode::RecoveryOnly
                    && permit.is_some()
                    && unsettled.values().any(|r| *r == Reason::Unknown)
                {
                    return Err(Error::OutcomeUnknown);
                }
                let (outcome, frame) = self
                    .drive(
                        target,
                        &verified,
                        permit.map(|p| (stored.frame.as_slice(), dirty.generation, p)),
                    )
                    .await?;
                match frame {
                    Some(frame) => settled(stored, outcome, frame)?,
                    None => stored,
                }
            } else {
                stored
            };
            let reason = match stored.entry.outcome.as_str() {
                "unknown" => Some(Reason::Unknown),
                "failed" => Some(Reason::Failed),
                "deleted" | "deleted_prior" | "observed" => None,
                _ => return Err(Error::JournalOutcome),
            };
            if let Some(reason) = reason {
                unsettled.insert(id, reason);
                outstanding.insert(step.resource, Obligation { dispatch: Some(id), reason });
            }
            journals.insert(id, stored);
        }
        if deferred {
            return Err(Error::OutcomeUnknown);
        }
        let mut h = self.charged(d).await?;
        if h.dirty != dirty
            || dispatch::journal_root(journals.values().map(|s| &s.entry))
                .map_err(Refusal::Dispatch)?
                != h.journal_root
        {
            return Err(Error::InvalidResponse);
        }
        let mut obligations = None;
        if !outstanding.is_empty() || h.obligations_root.is_some() {
            let mut update = obligations_update(&h, outstanding)?;
            update.expected_root = self.record_with_proofs(&update, request()?, &proofs).await?;
            if unsettled.values().any(|r| *r == Reason::Unknown) {
                return Err(Error::OutcomeUnknown);
            }
            h = self.charged(d).await?;
            if update.expected_root.is_some() {
                obligations = Some(update)
            }
        }
        self.candidate(d, key, h, journals, obligations, read).await
    }
}

fn pending(
    d: &Deployment<'_>,
    id: DispatchId,
    step: &RemoteStep<'_>,
    predecessor: u64,
) -> Result<Snapshot, Error> {
    let frame = d.pending(id).ok_or(Error::InvalidObject)?;
    let a = d.batch().approvals();
    let entry = JournalEntry {
        stage: a.plan().stage(),
        operation: a.plan().operation(),
        dispatch: id,
        resource: step.resource,
        predecessor,
        outcome: "pending".into(),
        length: frame.len() as u64,
        version: digest(frame),
    };
    Ok(Snapshot {
        entry,
        frame: frame.into(),
        intent: a.intent(id).ok_or(Error::InvalidObject)?.into(),
        admitted: false,
        attempt: 0,
        not_applied_final: false,
    })
}
fn settled(mut saved: Snapshot, outcome: Outcome, frame: Vec<u8>) -> Result<Snapshot, Error> {
    saved.entry.outcome = match outcome {
        Outcome::Failed => "failed",
        Outcome::Unknown => "unknown",
        Outcome::Observed => "observed",
        Outcome::Deleted => "deleted",
        Outcome::DeletedPrior => "deleted_prior",
        Outcome::Pending => return Err(Error::JournalOutcome),
    }
    .into();
    saved.admitted = true;
    saved.attempt = 1;
    saved.entry.length = frame.len() as u64;
    saved.entry.version = digest(&frame);
    saved.frame = frame;
    Ok(saved)
}
fn obligations_update(
    h: &ChargedHeader,
    entries: BTreeMap<ResourceId, Obligation>,
) -> Result<ObligationUpdate, Error> {
    let phase = match h.phase {
        WorkPhase::Applying => "applying",
        WorkPhase::Recovering => "recovering",
        _ => return Err(Error::NotAdmitted),
    };
    Ok(ObligationUpdate {
        operation: h.operation,
        phase: phase.into(),
        expected_root: h.obligations_root.clone(),
        expected_journal: h.journal_root.clone(),
        entries: entries.into_iter().map(|(key, value)| ObligationEntry { key, value }).collect(),
    })
}
