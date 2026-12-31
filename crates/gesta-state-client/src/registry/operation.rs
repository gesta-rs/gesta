//! Stage operations under one writer grant. Replay a lost answer with the same request id
//! and arguments. After takeover, bind the original operation to the new grant and use fresh ids.

mod abort;
mod deployment;
mod journal;
mod publish;
mod recovery;
mod resolution;
pub use abort::*;
pub use journal::*;
pub use publish::*;
pub use recovery::*;
pub use resolution::*;

use super::{Error, RegistryClient, hash};
use gesta_iac::capacity::{
    Bounds, Charge, Dirty, FrozenPlan, OPENING_BYTES, Open, Phase, Release, Reservation, Summary,
};
use gesta_iac::identity::{CapacityId, OperationId, StageId, StoreId};
use gesta_iac::record::{MAX_COUNTER, transport};
use gesta_iac::registry::{Error as Refusal, Grant, Mode};
use gesta_state::http::{LEASE_HEADER, Method, REQUEST_HEADER, Request};
use gesta_state::v2::objects::digest;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

pub struct Operation<'a> {
    client: &'a RegistryClient,
    grant: &'a Grant,
    open: &'a Open,
    opening_membership: std::sync::OnceLock<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Opening {
    pub store: StoreId,
    pub stage: StageId,
    pub operation: OperationId,
    pub binding_generation: u64,
    pub membership_generation: u64,
    pub graph_generation: u64,
    pub ownership_epoch: u64,
    pub dirty: Clean,
    pub predecessor_head: String,
    pub requested_capacity: CapacityId,
    pub opening_bytes: u64,
    pub phase: Phase,
    // These slots must be present and empty in the immutable opening receipt.
    pub capacity: (),
    pub checkpoint: (),
    pub plan_root: (),
    pub journal_root: (),
    pub obligations_root: (),
    pub resolution_root: (),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Clean {
    pub generation: u64,
    pub root: (),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VersionKind {
    ApprovedIntent,
    Resource,
    Evidence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectKind {
    Plan,
    Resources,
    Ownership,
    Availability,
    EvidenceIndex,
    Affected,
    OwnerDelta,
    Inventory,
    Head,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Staged<K> {
    pub kind: K,
    pub id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frozen {
    pub phase: Phase,
    #[serde(deserialize_with = "Option::deserialize")]
    pub plan_root: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Released {
    released: bool,
}

#[derive(Debug, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum ReleaseStatus {
    Releasing(Release),
    Released { released: bool },
}

impl RegistryClient {
    /// Check the selected stage independently of the grant. Only the service can check
    /// the current token and deadline, so each call sends the full grant as well.
    pub fn operation<'a>(
        &'a self,
        stage: StageId,
        grant: &'a Grant,
        open: &'a Open,
    ) -> Result<Operation<'a>, Error> {
        self.check_store(grant.store)?;
        if grant.stage != stage {
            return Err(Refusal::WrongStage.into());
        }
        if (grant.mode == Mode::RecoveryOnly) != grant.operation.is_some()
            || !(1..=grant.writer_generation).contains(&grant.token)
        {
            return Err(Refusal::GrantMismatch.into());
        }
        if grant.operation.is_some_and(|op| op != open.operation) {
            return Err(Refusal::RecoveryOnly.into());
        }
        Ok(Operation { client: self, grant, open, opening_membership: Default::default() })
    }
}

impl Operation<'_> {
    async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        request: OperationId,
        mut body: Value,
    ) -> Result<T, Error> {
        body.as_object_mut()
            .ok_or(Refusal::BadRequest)?
            .insert("operation".into(), json!(self.open.operation));
        let req = Request::new(Method::Post, format!("/v2/stages/{}/{path}", self.grant.stage));
        self.send(req, request, body).await
    }

    async fn send<T: DeserializeOwned>(
        &self,
        req: Request,
        request: OperationId,
        mut body: Value,
    ) -> Result<T, Error> {
        body.as_object_mut().ok_or(Refusal::BadRequest)?.insert("grant".into(), json!(self.grant));
        // A full-size frame already fills the record codec's entire base64 allowance.
        // Encode the surrounding envelope separately from that limit.
        let bytes = if body.get("bytes").is_some() || body.get("record").is_some() {
            serde_json::to_vec(&body).map_err(|_| Refusal::BadRequest)?
        } else {
            transport::canonical(&body).map_err(|_| Refusal::BadRequest)?
        };
        let req = req
            .header(LEASE_HEADER, self.grant.token.to_string())
            .header(REQUEST_HEADER, request.to_string())
            .header("content-type", "application/json")
            .body(bytes);
        self.client.request(req).await
    }

    pub async fn open(&self, request: OperationId) -> Result<Opening, Error> {
        let reply: Opening = self.post("open", request, json!(self.open)).await?;
        self.check_opening(&reply)?;
        Ok(reply)
    }

    fn valid_membership(&self, generation: u64) -> bool {
        if let Some(pinned) = self.opening_membership.get() {
            return generation == *pinned;
        }
        generation == self.grant.membership_generation
            || (self.grant.operation == Some(self.open.operation)
                && (1..self.grant.membership_generation).contains(&generation))
    }

    fn check_opening(&self, reply: &Opening) -> Result<(), Error> {
        self.client.check_store(reply.store)?;
        if reply.stage != self.grant.stage
            || reply.operation != self.open.operation
            || reply.binding_generation != self.grant.binding_generation
            || !self.valid_membership(reply.membership_generation)
            || reply.graph_generation != self.grant.graph_generation
            || reply.ownership_epoch > MAX_COUNTER
            || reply.dirty.generation > MAX_COUNTER
            || reply.predecessor_head != self.open.predecessor
            || reply.requested_capacity != self.open.requested_capacity
            || reply.opening_bytes != OPENING_BYTES
            || reply.opening_bytes != self.open.opening_bytes
            || reply.phase != Phase::Opening
        {
            return Err(Error::InvalidResponse);
        }
        Ok(())
    }

    fn check_id(&self, id: CapacityId) -> Result<(), Error> {
        if id != self.open.requested_capacity {
            return Err(Refusal::ReservationMismatch.into());
        }
        Ok(())
    }

    /// Debit only the stage. This receipt does not permit staging or dispatch.
    pub async fn begin_capacity(
        &self,
        bounds: Bounds,
        reservation: Reservation,
        request: OperationId,
    ) -> Result<Charge, Error> {
        self.check_id(reservation.id)?;
        let reply: Charge = self
            .post(
                "capacity/begin",
                request,
                json!({"id":reservation.id,"bounds":bounds,"reservation":reservation}),
            )
            .await?;
        if reply.phase != Phase::StageCharged
            || reply.id != reservation.id
            || reply.stage != self.grant.stage
            || reply.operation != self.open.operation
            || reply.stage_bytes != reservation.stage_bytes
            || reply.index_bytes != reservation.index_bytes
        {
            return Err(Error::InvalidResponse);
        }
        Ok(reply)
    }

    pub async fn reserve_capacity(
        &self,
        bounds: Bounds,
        reservation: Reservation,
        request: OperationId,
    ) -> Result<Reservation, Error> {
        self.check_id(reservation.id)?;
        let body = json!({"bounds":bounds,"reservation":reservation});
        self.charge("capacity/reserve", body, reservation, request).await
    }

    /// Resume the persisted quote without submitting a new one.
    pub async fn resume_capacity(
        &self,
        expected: Reservation,
        request: OperationId,
    ) -> Result<Reservation, Error> {
        self.check_id(expected.id)?;
        self.charge("capacity/resume", json!({"id":expected.id}), expected, request).await
    }

    async fn charge(
        &self,
        path: &str,
        body: Value,
        expected: Reservation,
        request: OperationId,
    ) -> Result<Reservation, Error> {
        let reply: Reservation = self.post(path, request, body).await?;
        if reply != expected
            || reply.stage_bytes > MAX_COUNTER
            || reply.index_bytes > MAX_COUNTER
            || reply.emergency_bytes > reply.stage_bytes
        {
            return Err(Error::InvalidResponse);
        }
        Ok(reply)
    }

    /// Upload exact stored bytes, not a decoded private record or a JSON wrapper.
    pub async fn stage_version(
        &self,
        kind: VersionKind,
        bytes: &[u8],
        request: OperationId,
    ) -> Result<Staged<VersionKind>, Error> {
        let encoded = transport::encode(bytes).map_err(|_| Error::InvalidObject)?;
        self.stage(kind, digest(bytes), "bytes", Value::String(encoded), request).await
    }

    pub async fn stage_object(
        &self,
        kind: ObjectKind,
        object: Value,
        request: OperationId,
    ) -> Result<Staged<ObjectKind>, Error> {
        let id = digest(&transport::canonical(&object).map_err(|_| Error::InvalidObject)?);
        self.stage(kind, id, "object", object, request).await
    }

    async fn stage<K: Serialize + DeserializeOwned + PartialEq>(
        &self,
        kind: K,
        id: String,
        field: &str,
        content: Value,
        request: OperationId,
    ) -> Result<Staged<K>, Error> {
        let mut body = json!({"kind":kind,"id":id});
        body.as_object_mut().ok_or(Refusal::BadRequest)?.insert(field.into(), content);
        let reply: Staged<K> = self.post("staging", request, body).await?;
        if reply.kind != kind || reply.id != id {
            return Err(Error::InvalidResponse);
        }
        Ok(reply)
    }

    fn plan_args(&self, plan: &FrozenPlan) -> Result<Value, Error> {
        if plan.stage() != self.grant.stage {
            return Err(Refusal::WrongStage.into());
        }
        if plan.operation() != self.open.operation {
            return Err(Refusal::WrongOperation.into());
        }
        Ok(json!({"capacity":self.open.requested_capacity,"plan_root":plan.root()}))
    }

    pub async fn freeze_plan(
        &self,
        plan: &FrozenPlan,
        request: OperationId,
    ) -> Result<Frozen, Error> {
        let reply: Frozen = self.post("freeze-plan", request, self.plan_args(plan)?).await?;
        if reply.phase != Phase::Frozen || reply.plan_root.as_deref() != plan.root() {
            return Err(Error::InvalidResponse);
        }
        Ok(reply)
    }

    /// The stage counts resources. Compare its answer with the locally verified index.
    pub async fn admit_bounds(
        &self,
        plan: &FrozenPlan,
        request: OperationId,
    ) -> Result<Summary, Error> {
        #[derive(Deserialize)]
        #[serde(tag = "phase", rename_all = "snake_case")]
        enum Reply {
            Reserved(Summary),
        }
        let Reply::Reserved(reply) =
            self.post("admit-bounds", request, self.plan_args(plan)?).await?;
        if reply.stage != plan.stage()
            || reply.operation != plan.operation()
            || reply.capacity != self.open.requested_capacity
            || reply.plan_root.as_deref() != plan.root()
            || reply.resources != plan.resources()
        {
            return Err(Error::InvalidResponse);
        }
        Ok(reply)
    }

    pub async fn begin_capacity_release(
        &self,
        request: OperationId,
    ) -> Result<ReleaseStatus, Error> {
        let id = self.open.requested_capacity;
        let reply = self.post("capacity/begin-release", request, json!({"id":id})).await?;
        match &reply {
            ReleaseStatus::Releasing(r)
                if r.phase == Phase::Releasing
                    && r.stage == self.grant.stage
                    && r.operation == self.open.operation
                    && r.id == id =>
            {
                Ok(reply)
            }
            ReleaseStatus::Released { released: true } => Ok(reply),
            _ => Err(Error::InvalidResponse),
        }
    }

    /// The service requires a terminal receipt before crediting either pool.
    pub async fn release_capacity(&self, request: OperationId) -> Result<(), Error> {
        let reply: Released = self
            .post("capacity/release", request, json!({"id":self.open.requested_capacity}))
            .await?;
        if !reply.released {
            return Err(Error::InvalidResponse);
        }
        Ok(())
    }
}
