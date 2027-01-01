use super::*;
use gesta_iac::{
    dispatch::JournalWrite,
    identity::{DispatchId, InstanceId, ResourceId},
    ownership::ClaimStatus,
    reservation::{Row, Status},
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReservedOwner {
    pub declaration: Row,
    pub instance: InstanceId,
    pub operation: OperationId,
    pub owner_generation: u64,
    pub resource: ResourceId,
    pub stage: StageId,
    pub status: ClaimStatus,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Version {
    pub length: u64,
    pub version: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Pending,
    Unknown,
    Observed,
    Deleted,
    DeletedPrior,
    Failed,
}

pub struct JournalMutation<'a> {
    pub resource: ResourceId,
    pub dispatch: DispatchId,
    pub outcome: Outcome,
    pub write: JournalWrite<'a>,
    /// Omit for ordinary writes. A reduced approval must pin its resolution index.
    pub resolution_root: Option<&'a str>,
}

impl Operation<'_> {
    /// Reserve an unpublished declaration and its inactive instance claim together.
    pub async fn reserve_owner(
        &self,
        row: &Row,
        request: OperationId,
    ) -> Result<ReservedOwner, Error> {
        if row.stage() != self.grant.stage {
            return Err(Refusal::WrongStage.into());
        }
        if row.operation() != self.open.operation {
            return Err(Refusal::WrongOperation.into());
        }
        if row.status() != Status::Reserved || row.instance().is_none() {
            return Err(Refusal::BadRequest.into());
        }
        let mut body = json!(row);
        let fields = body.as_object_mut().ok_or(Refusal::BadRequest)?;
        fields.remove("status");
        fields.insert("stage".into(), json!(row.stage()));
        let reply: ReservedOwner = self.post("owners/reserve", request, body).await?;
        if reply.declaration != *row
            || reply.status != ClaimStatus::Reserved
            || reply.owner_generation != 1
            || reply.stage != row.stage()
            || reply.operation != row.operation()
            || reply.resource != row.resource()
            || Some(reply.instance) != row.instance()
        {
            return Err(Error::InvalidResponse);
        }
        Ok(reply)
    }

    /// `root` commits to all dirty members after adding this sorted batch.
    pub async fn mark_dirty(
        &self,
        expected_generation: u64,
        members: &[ResourceId],
        root: Option<&str>,
        request: OperationId,
    ) -> Result<Dirty, Error> {
        if expected_generation >= MAX_COUNTER {
            return Err(Refusal::CounterExhausted.into());
        }
        if members.len() > 256
            || !members.is_sorted_by(|a, b| a < b)
            || root.is_some_and(|s| !hash(s))
            || (root.is_none() && !members.is_empty())
        {
            return Err(Refusal::BadRequest.into());
        }
        let mark: Dirty = self
            .post(
                "dirty",
                request,
                json!({"expected_generation":expected_generation,"members":members,"root":root}),
            )
            .await?;
        if mark.generation != expected_generation + 1 || mark.root.as_deref() != root {
            return Err(Error::InvalidResponse);
        }
        Ok(mark)
    }

    /// A pending CAS asks the stage to check dirty coverage, prerequisites and ownership.
    /// Replaying the receipt proves durability, not permission to repeat a provider call.
    pub async fn record_journal(
        &self,
        mutation: &JournalMutation<'_>,
        request: OperationId,
    ) -> Result<Version, Error> {
        self.write_journal("journal", mutation, request).await
    }

    /// Authorize the first send only if this transaction inserts a new pending
    /// slot. If the reply is lost, even an identical retry must recover rather
    /// than send. Ordinary journal receipts remain replayable.
    pub async fn start_dispatch(
        &self,
        mutation: &JournalMutation<'_>,
        request: OperationId,
    ) -> Result<Version, Error> {
        if mutation.outcome != Outcome::Pending {
            return Err(Refusal::BadRequest.into());
        }
        self.write_journal("journal/start", mutation, request).await
    }

    /// Consume the send permit for a separately recorded pending version.
    /// Recheck the current dirty generation even if the journal version did not
    /// change. A lost reply requires observation, not another provider send.
    pub async fn admit_dispatch(
        &self,
        pending: &JournalMutation<'_>,
        request: OperationId,
    ) -> Result<(), Error> {
        let Some(generation) = pending.write.dirty_generation else {
            return Err(Refusal::BadRequest.into());
        };
        if pending.outcome != Outcome::Pending
            || pending.write.expected.is_some()
            || pending.write.frame.is_empty()
            || generation > MAX_COUNTER
            || pending.resolution_root.is_some_and(|s| !hash(s))
        {
            return Err(Refusal::BadRequest.into());
        }
        let mut body = json!({"dispatch":pending.dispatch,"resource":pending.resource,"dirty_generation":generation,"version":digest(pending.write.frame)});
        if let Some(root) = pending.resolution_root {
            body.as_object_mut()
                .ok_or(Refusal::BadRequest)?
                .insert("resolution_root".into(), root.into());
        }
        let result: Value = self.post("journal/admit", request, body).await?;
        if result != json!({"allowed":true}) {
            return Err(Error::InvalidResponse);
        }
        Ok(())
    }

    async fn write_journal(
        &self,
        path: &str,
        mutation: &JournalMutation<'_>,
        request: OperationId,
    ) -> Result<Version, Error> {
        let write = &mutation.write;
        let pending = mutation.outcome == Outcome::Pending;
        if pending != write.dirty_generation.is_some()
            || pending != write.expected.is_none()
            || write.expected.is_some_and(|s| !hash(s))
            || mutation.resolution_root.is_some_and(|s| !hash(s))
            || write.dirty_generation.is_some_and(|n| n > MAX_COUNTER)
            || write.frame.is_empty()
        {
            return Err(Refusal::BadRequest.into());
        }
        let mut body = json!({"resource":mutation.resource,"dispatch":mutation.dispatch,"outcome":mutation.outcome,"expected":write.expected});
        let fields = body.as_object_mut().ok_or(Refusal::BadRequest)?;
        if let Some(generation) = write.dirty_generation {
            fields.insert("dirty_generation".into(), generation.into());
        }
        if let Some(root) = mutation.resolution_root {
            fields.insert("resolution_root".into(), root.into());
        }
        fields.insert(
            "record".into(),
            Value::String(transport::encode(write.frame).map_err(|_| Error::InvalidObject)?),
        );
        let reply: Version = self.post(path, request, body).await?;
        if reply.length != write.frame.len() as u64 || reply.version != digest(write.frame) {
            return Err(Error::InvalidResponse);
        }
        Ok(reply)
    }
}
