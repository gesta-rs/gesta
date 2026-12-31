use super::*;
use gesta_iac::{capacity::Costs, registered::Deployment};

fn request() -> Result<OperationId, Error> {
    OperationId::candidate().map_err(|_| Refusal::Io.into())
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
