use super::{Error, Grant, Lease, OperationId, Refusal, RegistryClient, pins::PlanningSample};
use gesta_iac::{
    Providers, Reference, Stack,
    identity::PinId,
    record::RecordKey,
    registered::{self, Budget, Deployment, Destination, PinnedWriter, Plan, Quote},
    registry::ReferenceBindings,
};
use std::collections::BTreeMap;

/// A read-only preview of a registered stage. It holds no lease and no live pin.
pub struct Preview<'a> {
    client: &'a RegistryClient,
    stack: &'a Stack,
    bindings: ReferenceBindings,
    sampled: gesta_iac::registry::ReadPin,
    plan: Plan<'a>,
}

/// A writer for one approved preview. Keep the original grant for renewal or
/// release retries. Recovery-only grants can resume their operation, not compile.
pub struct Session<'p, 'a> {
    preview: &'p Preview<'a>,
    grant: Grant,
}

fn engine(error: registered::Error) -> Error {
    match error {
        registered::Error::Registry(e) => e.into(),
        registered::Error::Dispatch(e) => Refusal::Dispatch(e).into(),
        registered::Error::Stale => Refusal::StaleBinding.into(),
        _ => Error::InvalidObject,
    }
}

impl RegistryClient {
    /// Resolve references and sample a registered program without a writer.
    /// The caller supplies producer values under the exact reference spellings.
    pub async fn preview<'a>(
        &'a self,
        stack: &'a Stack,
        providers: &'a Providers,
        key: &RecordKey<'_>,
        external: BTreeMap<Reference, serde_json::Value>,
        now: impl Fn() -> u64,
    ) -> Result<Preview<'a>, Error> {
        let bindings = ReferenceBindings::preview(self, stack).await?;
        let binding = bindings.consumer.binding.as_ref().ok_or(Refusal::UnknownStage)?;
        let sample = self.current_sample(binding, now).await?;
        let snapshot = sample.snapshot(key)?;
        if bindings.consumer.metadata.membership_generation != snapshot.pin().membership_generation
        {
            return Err(Refusal::StaleMembership.into());
        }
        let (plan, _) = snapshot.plan(stack, providers, external).map_err(engine)?;
        Ok(Preview { client: self, stack, bindings, sampled: sample.into_pin(), plan })
    }
}

impl<'a> Preview<'a> {
    pub fn plan(&self) -> &Plan<'a> {
        &self.plan
    }
    pub fn revision(&self) -> u64 {
        self.sampled.revision
    }

    /// Reject a stale preview before acquiring. Check it again after acquisition
    /// in `prepare`; the open transaction finally compares the same predecessor.
    pub async fn acquire(
        &self,
        lease: &Lease,
        now: impl FnOnce() -> u64,
    ) -> Result<Session<'_, 'a>, Error> {
        let plan = self.plan.pin();
        let pin_id = PinId::candidate().map_err(|_| Refusal::Io)?;
        let open = OperationId::candidate().map_err(|_| Refusal::Io)?;
        let release = OperationId::candidate().map_err(|_| Refusal::Io)?;
        let pin =
            self.client.pin_resources(&plan.binding, self.revision(), pin_id, now, open).await?;
        let snapshot = pin.snapshot();
        let valid = snapshot.head == self.sampled.head
            && plan.ownership_epoch == snapshot.ownership_epoch
            && snapshot.dirty == self.sampled.dirty;
        pin.release(release).await?;
        if !valid {
            return Err(Refusal::Restart.into());
        }
        let grant = self.bindings.admit(self.client, self.stack, lease).await?;
        Ok(Session { preview: self, grant })
    }
}
impl<'a> Session<'_, 'a> {
    pub fn grant(&self) -> &Grant {
        &self.grant
    }
    pub async fn renew(&mut self, ttl_ms: u64, request: OperationId) -> Result<(), Error> {
        self.grant = self.preview.client.renew(&self.grant, ttl_ms, request).await?;
        Ok(())
    }
    pub async fn release(&self, request: OperationId) -> Result<u64, Error> {
        self.preview.client.release(&self.grant, request).await
    }

    /// Prepare once. Keep the sample and deployment for retries, including
    /// settlement of an ambiguous provider reply. No cloud calls or debits yet.
    pub async fn prepare(
        &self,
        key: &RecordKey<'_>,
        operation: OperationId,
        budget: Budget,
        quote: impl FnMut(Destination<'_>) -> Result<Quote, registered::Error>,
        now: impl Fn() -> u64,
    ) -> Result<(Deployment<'a>, PlanningSample), Error> {
        self.grant.authorize(gesta_iac::registry::Action::Deploy, operation, None, None)?;
        let p = self.preview;
        let sample = p.client.planning_sample(&p.plan.pin().binding, p.revision(), now).await?;
        if sample.pin().dirty != p.sampled.dirty {
            return Err(Refusal::Restart.into());
        }
        let snapshot = sample.snapshot(key)?;
        let writer = PinnedWriter {
            grant: &self.grant,
            key,
            bindings: &p.bindings,
            pin: sample.pin(),
            head: sample.head(),
            read: &|id| sample.read(id),
        };
        let batch = p.plan.compile_pinned(&writer, snapshot, operation, quote).map_err(engine)?;
        Ok((
            batch
                .prepare_remote(&self.grant, key, budget, RegistryClient::COSTS)
                .map_err(engine)?,
            sample,
        ))
    }
}
