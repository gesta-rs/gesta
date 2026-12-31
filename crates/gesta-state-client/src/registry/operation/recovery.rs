use super::*;
use gesta_iac::{
    dispatch::JournalEntry,
    identity::{DispatchId, EvidenceId, InstanceId, ResourceId},
    record::MAX_FRAME,
};

mod obligations;
mod publication;
pub use publication::*;

impl RegistryClient {
    /// Recover the opening arguments after takeover without the caller's files.
    /// This does not open another operation or authorize any provider call.
    pub async fn pending_open(&self, grant: &Grant, request: OperationId) -> Result<Open, Error> {
        self.check_store(grant.store)?;
        let operation = grant
            .operation
            .filter(|_| grant.mode == Mode::RecoveryOnly)
            .ok_or(Refusal::GrantMismatch)?;
        let req = Request::new(
            Method::Post,
            format!("/v2/stages/{}/operations/{operation}/recover/header", grant.stage),
        )
        .header(LEASE_HEADER, grant.token.to_string())
        .header(REQUEST_HEADER, request.to_string())
        .json(&json!({"grant":grant}));
        let header: Header = self.request(req).await?;
        let (predecessor, requested_capacity) = match &header {
            Header::Opening(h) => (&h.predecessor_head, h.requested_capacity),
            Header::Charged(h) => (&h.predecessor_head, h.capacity.id),
        };
        if !hash(predecessor) {
            return Err(Error::InvalidResponse);
        }
        let open = Open {
            operation,
            predecessor: predecessor.clone(),
            requested_capacity,
            opening_bytes: OPENING_BYTES,
            required: vec!["core.3".into(), "operation.1".into()],
        };
        self.operation(grant.stage, grant, &open)?.check_header(&header)?;
        Ok(open)
    }
}

fn valid_roots(roots: &[&Option<String>]) -> bool {
    roots.iter().all(|r| r.as_deref().is_none_or(hash))
}
fn valid_version(length: u64, version: &str) -> bool {
    (1..=MAX_FRAME as u64).contains(&length) && hash(version)
}
fn valid_capacity(r: &Reservation, id: CapacityId) -> bool {
    r.id == id
        && (1..=MAX_COUNTER).contains(&r.stage_bytes)
        && (1..=r.stage_bytes).contains(&r.emergency_bytes)
        && r.index_bytes <= MAX_COUNTER
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum Header {
    Opening(Opening),
    Charged(ChargedHeader),
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkPhase {
    Ready,
    Frozen,
    Reserved,
    Applying,
    Recovering,
    Checkpointed,
    Preparing,
    Installing,
    Published,
    Completed,
    Aborting,
    Releasing,
    Released,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChargedHeader {
    pub store: StoreId,
    pub stage: StageId,
    pub operation: OperationId,
    pub binding_generation: u64,
    pub graph_generation: u64,
    pub membership_generation: u64,
    pub ownership_epoch: u64,
    pub predecessor_head: String,
    pub capacity: Reservation,
    pub dirty: Dirty,
    pub phase: WorkPhase,
    #[serde(deserialize_with = "Option::deserialize")]
    pub checkpoint: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub plan_root: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub journal_root: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub obligations_root: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub resolution_root: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PriorRoots {
    pub predecessor: String,
    #[serde(deserialize_with = "Option::deserialize")]
    pub evidence_root: Option<String>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PlanAction {
    Create,
    Update,
    Delete,
    Cleanup,
    Retain,
    ReplaceCreateFirst,
    ReplaceDeleteFirst,
    CreateReplacement,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PlanValue {
    pub resource: ResourceId,
    pub instance: InstanceId,
    pub action: PlanAction,
    #[serde(deserialize_with = "Option::deserialize")]
    pub requires: Option<DispatchId>,
    pub intent: Version,
}
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PlanEntry {
    pub key: DispatchId,
    pub value: PlanValue,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceEntry {
    pub key: EvidenceId,
    pub value: Version,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, bound(deserialize = "T: Deserialize<'de>, C: Deserialize<'de>"))]
pub struct RecoveryPage<T, C> {
    pub entries: Vec<T>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub next: Option<C>,
}

/// The service supplied bytes matching this public slot. The engine still authenticates
/// the sealed frame against its trusted binding and record identity.
pub struct Recovered<T> {
    pub entry: T,
    pub frame: Vec<u8>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Record<T> {
    entry: T,
    record: String,
}
impl<T> Record<T> {
    fn decode(self, slot: impl FnOnce(&T) -> (u64, &str)) -> Result<Recovered<T>, Error> {
        let (length, version) = slot(&self.entry);
        if !valid_version(length, version) || self.record.len() != (length as usize * 8).div_ceil(6)
        {
            return Err(Error::InvalidResponse);
        }
        let frame = transport::decode(&self.record).map_err(|_| Error::InvalidResponse)?;
        if digest(&frame) != version {
            return Err(Error::InvalidResponse);
        }
        Ok(Recovered { entry: self.entry, frame })
    }
}

type Position = (ResourceId, DispatchId);
fn cursor(token: &str, root: &str) -> Option<Position> {
    #[derive(Deserialize, Serialize)]
    #[serde(deny_unknown_fields)]
    struct Cursor {
        after: Position,
        root: String,
    }
    if token.len() > 256 {
        return None;
    }
    let bytes = transport::decode(token).ok()?;
    let cursor: Cursor = serde_json::from_slice(&bytes).ok()?;
    (cursor.root == root && serde_json::to_vec(&cursor).ok()? == bytes).then_some(cursor.after)
}

impl Operation<'_> {
    pub(super) fn recovery(&self, suffix: &str) -> Request {
        Request::new(
            Method::Post,
            format!(
                "/v2/stages/{}/operations/{}/recover/{suffix}",
                self.grant.stage, self.open.operation
            ),
        )
    }
    pub async fn recover_header(&self, request: OperationId) -> Result<Header, Error> {
        let header = self.send(self.recovery("header"), request, json!({})).await?;
        self.check_header(&header)?;
        Ok(header)
    }
    fn check_header(&self, header: &Header) -> Result<(), Error> {
        match header {
            Header::Opening(reply) => self.check_opening(reply)?,
            Header::Charged(h) => {
                self.client.check_store(h.store)?;
                if h.stage != self.grant.stage
                    || h.operation != self.open.operation
                    || h.binding_generation != self.grant.binding_generation
                    || h.graph_generation != self.grant.graph_generation
                    || !self.valid_membership(h.membership_generation)
                    || h.ownership_epoch > MAX_COUNTER
                    || h.dirty.generation > MAX_COUNTER
                    || h.predecessor_head != self.open.predecessor
                    || !valid_capacity(&h.capacity, self.open.requested_capacity)
                    || !valid_roots(&[
                        &h.dirty.root,
                        &h.checkpoint,
                        &h.plan_root,
                        &h.journal_root,
                        &h.obligations_root,
                        &h.resolution_root,
                    ])
                    || (h.phase == WorkPhase::Ready && h.plan_root.is_some())
                    || match h.phase {
                        WorkPhase::Checkpointed
                        | WorkPhase::Preparing
                        | WorkPhase::Installing
                        | WorkPhase::Published
                        | WorkPhase::Completed => h.checkpoint.is_none(),
                        // Abort can retire a reservation before or after a checkpoint.
                        WorkPhase::Aborting | WorkPhase::Releasing | WorkPhase::Released => false,
                        _ => h.checkpoint.is_some(),
                    }
                {
                    return Err(Error::InvalidResponse);
                }
            }
        }
        let generation = match header {
            Header::Opening(h) => h.membership_generation,
            Header::Charged(h) => h.membership_generation,
        };
        if *self.opening_membership.get_or_init(|| generation) != generation {
            return Err(Error::InvalidResponse);
        }
        Ok(())
    }
    pub async fn recover_roots(&self, request: OperationId) -> Result<PriorRoots, Error> {
        let roots: PriorRoots = self.send(self.recovery("roots"), request, json!({})).await?;
        if roots.predecessor != self.open.predecessor || !valid_roots(&[&roots.evidence_root]) {
            return Err(Error::InvalidResponse);
        }
        Ok(roots)
    }
    pub async fn recover_plan(
        &self,
        root: &str,
        after: Option<DispatchId>,
        limit: usize,
        request: OperationId,
    ) -> Result<RecoveryPage<PlanEntry, DispatchId>, Error> {
        if !(1..=256).contains(&limit) {
            return Err(Refusal::InvalidLimit.into());
        }
        let page: RecoveryPage<PlanEntry, DispatchId> = self
            .send(self.recovery("plan"), request, json!({"root":root,"after":after,"limit":limit}))
            .await?;
        let mut prior = after;
        if page.entries.len() > limit {
            return Err(Error::InvalidResponse);
        }
        for e in &page.entries {
            if prior.is_some_and(|k| k >= e.key)
                || !valid_version(e.value.intent.length, &e.value.intent.version)
                || e.value.requires == Some(e.key)
            {
                return Err(Error::InvalidResponse);
            }
            prior = Some(e.key);
        }
        if page.next.is_some() && (page.entries.is_empty() || page.next != prior) {
            return Err(Error::InvalidResponse);
        }
        Ok(page)
    }
    pub async fn recover_intent(
        &self,
        root: &str,
        expected: &PlanEntry,
        request: OperationId,
    ) -> Result<Recovered<PlanEntry>, Error> {
        let reply: Record<PlanEntry> = self
            .send(self.recovery("intent"), request, json!({"root":root,"dispatch":expected.key}))
            .await?;
        if &reply.entry != expected {
            return Err(Error::InvalidResponse);
        }
        reply.decode(|e| (e.value.intent.length, &e.value.intent.version))
    }
    /// Enumerate the pinned predecessor's evidence slots even when planning is dirty.
    pub async fn recover_evidence_index(
        &self,
        root: &str,
        after: Option<EvidenceId>,
        limit: usize,
        request: OperationId,
    ) -> Result<RecoveryPage<EvidenceEntry, EvidenceId>, Error> {
        if !(1..=256).contains(&limit) {
            return Err(Refusal::InvalidLimit.into());
        }
        let page: RecoveryPage<EvidenceEntry, EvidenceId> = self
            .send(
                self.recovery("evidence-index"),
                request,
                json!({"root":root,"after":after,"limit":limit}),
            )
            .await?;
        if page.entries.len() > limit {
            return Err(Error::InvalidResponse);
        }
        let mut prior = after;
        for entry in &page.entries {
            if prior.is_some_and(|key| key >= entry.key)
                || !valid_version(entry.value.length, &entry.value.version)
            {
                return Err(Error::InvalidResponse);
            }
            prior = Some(entry.key);
        }
        if page.next.is_some() && (page.entries.is_empty() || page.next != prior) {
            return Err(Error::InvalidResponse);
        }
        Ok(page)
    }
    pub async fn recover_evidence(
        &self,
        root: &str,
        evidence: EvidenceId,
        request: OperationId,
    ) -> Result<Recovered<EvidenceEntry>, Error> {
        let reply: Record<EvidenceEntry> = self
            .send(self.recovery("evidence"), request, json!({"root":root,"evidence":evidence}))
            .await?;
        if reply.entry.key != evidence {
            return Err(Error::InvalidResponse);
        }
        reply.decode(|e| (e.value.length, &e.value.version))
    }
    /// A cursor pins both the journal root and the last returned resource/dispatch pair.
    pub async fn recover_journal_page(
        &self,
        root: &str,
        predecessor: u64,
        limit: usize,
        token: Option<&str>,
        request: OperationId,
    ) -> Result<RecoveryPage<JournalEntry, String>, Error> {
        if !(1..=256).contains(&limit) {
            return Err(Refusal::InvalidLimit.into());
        }
        let mut req = self.recovery("journal").query("limit", limit);
        let mut prior = None;
        if let Some(t) = token {
            prior = Some(cursor(t, root).ok_or(Refusal::Restart)?);
            req = req.query("cursor", t);
        }
        let page: RecoveryPage<JournalEntry, String> =
            self.send(req, request, json!({"root":root})).await?;
        if page.entries.len() > limit {
            return Err(Error::InvalidResponse);
        }
        for e in &page.entries {
            let key = (e.resource, e.dispatch);
            if e.stage != self.grant.stage
                || e.operation != self.open.operation
                || e.predecessor != predecessor
                || e.predecessor > MAX_COUNTER
                || !valid_version(e.length, &e.version)
                || !matches!(
                    e.outcome.as_str(),
                    "pending" | "unknown" | "observed" | "deleted_prior" | "deleted" | "failed"
                )
                || prior.is_some_and(|p| p >= key)
            {
                return Err(Error::InvalidResponse);
            }
            prior = Some(key);
        }
        if page.next.as_ref().is_some_and(|t| page.entries.is_empty() || cursor(t, root) != prior) {
            return Err(Error::InvalidResponse);
        }
        Ok(page)
    }
    pub(super) async fn read_attempt(
        &self,
        root: &str,
        expected: &JournalEntry,
        request: OperationId,
    ) -> Result<(Recovered<JournalEntry>, bool), Error> {
        if expected.outcome != "pending" {
            return Ok((self.recover_journal(root, expected, request).await?, true));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Pending {
            entry: JournalEntry,
            record: String,
            admitted: bool,
        }
        let req = self.recovery(&format!("journal/{}/{}", expected.resource, expected.dispatch));
        let reply: Pending =
            self.send(req, request, json!({"root":root, "include_admission":true})).await?;
        if expected.stage != self.grant.stage
            || expected.operation != self.open.operation
            || &reply.entry != expected
        {
            return Err(Error::InvalidResponse);
        }
        let record = Record { entry: reply.entry, record: reply.record };
        Ok((record.decode(|e| (e.length, &e.version))?, reply.admitted))
    }

    pub async fn recover_journal(
        &self,
        root: &str,
        expected: &JournalEntry,
        request: OperationId,
    ) -> Result<Recovered<JournalEntry>, Error> {
        if expected.stage != self.grant.stage {
            return Err(Refusal::WrongStage.into());
        }
        if expected.operation != self.open.operation {
            return Err(Refusal::WrongOperation.into());
        }
        let req = self.recovery(&format!("journal/{}/{}", expected.resource, expected.dispatch));
        let reply: Record<JournalEntry> = self.send(req, request, json!({"root":root})).await?;
        if &reply.entry != expected {
            return Err(Error::InvalidResponse);
        }
        reply.decode(|e| (e.length, &e.version))
    }
}
