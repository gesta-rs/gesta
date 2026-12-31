use super::*;
use gesta_iac::{
    Providers,
    capacity::Costs,
    dispatch::{JournalWrite, VerifiedJournal},
    registered::Deployment,
    reservation::Row,
};

fn request() -> Result<OperationId, Error> {
    OperationId::candidate().map_err(|_| Refusal::Io.into())
}

impl Operation<'_> {
    /// Send a new create only after preflight and a fresh pending insert. Pass
    /// `None` after a lost answer to observe a verified stored slot instead.
    /// Never report an effect as settled until its conditional write succeeds.
    pub async fn dispatch_create(
        &self,
        providers: &Providers,
        row: &Row,
        journal: &VerifiedJournal<'_>,
        pending: Option<(&[u8], u64)>,
    ) -> Result<Outcome, Error> {
        let entry = journal.entry();
        if entry.stage != self.grant.stage || entry.operation != self.open.operation {
            return Err(Error::InvalidObject);
        }
        let result = if let Some((frame, generation)) = pending {
            if entry.version != digest(frame) || entry.length != frame.len() as u64 {
                return Err(Error::InvalidObject);
            }
            let mutation = JournalMutation {
                resource: entry.resource,
                dispatch: entry.dispatch,
                outcome: Outcome::Pending,
                write: JournalWrite { frame, expected: None, dirty_generation: Some(generation) },
                resolution_root: None,
            };
            let id = request()?;
            let mut refusal = None;
            let permit = async {
                refusal = self.start_dispatch(&mutation, id).await.err();
                refusal.is_none()
            };
            let result = journal.start_create(providers, row, permit).await;
            if let Some(e) = refusal {
                return Err(e);
            }
            result?
        } else {
            let Header::Charged(header) = self.recover_header(request()?).await? else {
                return Err(Error::NotAdmitted);
            };
            let root = header.journal_root.ok_or(Error::NotAdmitted)?;
            self.recover_journal(&root, entry, request()?).await?;
            journal.recover_create(providers, row).await?
        };
        let outcome = match result.outcome.as_str() {
            "observed" => Outcome::Observed,
            "failed" => Outcome::Failed,
            "unknown" => Outcome::Unknown,
            _ => return Err(Error::JournalOutcome),
        };
        if let Some(frame) = result.frame {
            self.record_journal(
                &JournalMutation {
                    resource: entry.resource,
                    dispatch: entry.dispatch,
                    outcome,
                    write: JournalWrite {
                        frame: &frame,
                        expected: Some(&entry.version),
                        dirty_generation: None,
                    },
                    resolution_root: None,
                },
                request()?,
            )
            .await?;
        }
        Ok(outcome)
    }
}

impl RegistryClient {
    /// The isolated v2 service charges two stage pages, a bounded leaf cache,
    /// three shadow slots and one receipt per resource. The server checks each cost.
    pub const COSTS: Costs = Costs {
        stage_overhead: 131072,
        cache_per_resource: 2048,
        cache_slots: 32,
        shadow_per_resource: 6144,
        receipts_per_resource: 2048,
        frontier: 8192,
        overhead: 16384,
    };

    /// Charge the compiled proposal, stage approvals before their referencing
    /// pages, admit the exact plan and reserve its unpublished declarations.
    /// Replay this same deployment after a lost reply; never recompile on retry.
    /// Dirty coverage and a journal CAS are still required before dispatch.
    pub async fn admit_deployment<'a>(
        &'a self,
        grant: &'a Grant,
        deployment: &'a Deployment<'_>,
    ) -> Result<Operation<'a>, Error> {
        let batch = deployment.batch();
        let approvals = batch.approvals();
        let plan = approvals.plan();
        let op = self.operation(plan.stage(), grant, deployment.opening())?;
        grant.authorize(gesta_iac::registry::Action::Deploy, plan.operation(), None, None)?;
        let opened = op.open(plan.operation()).await?;
        let base = batch.predecessor();
        if opened.ownership_epoch != base.ownership_epoch
            || opened.dirty.generation != base.dirty.generation
            || base.dirty.root.is_some()
        {
            return Err(Refusal::Capacity(gesta_iac::capacity::Error::StalePlan).into());
        }
        op.reserve_capacity(
            deployment.bounds(),
            deployment.reservation(),
            deployment.capacity_request(),
        )
        .await?;
        for &id in approvals.order() {
            let frame = approvals.intent(id).ok_or(Error::InvalidObject)?;
            op.stage_version(VersionKind::ApprovedIntent, frame, request()?).await?;
        }
        for (id, bytes) in approvals.pages().map_err(|_| Error::InvalidObject)? {
            let page = transport::parse(bytes).map_err(|_| Error::InvalidObject)?;
            if op.stage_object(ObjectKind::Plan, page, request()?).await?.id != id {
                return Err(Error::InvalidResponse);
            }
        }
        op.freeze_plan(plan, request()?).await?;
        op.admit_bounds(plan, request()?).await?;
        for row in batch.declarations() {
            op.reserve_owner(row, request()?).await?;
        }
        Ok(op)
    }
}
