use super::*;

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointResult {
    Success,
    Maintenance,
    Partial,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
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
    #[serde(deserialize_with = "Option::deserialize")]
    pub plan_root: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub journal_root: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub obligations_root: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub resolution_root: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub affected: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub availability: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub evidence_root: Option<String>,
    pub result: CheckpointResult,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub operation: OperationId,
    pub stage: StageId,
    pub membership_generation: u64,
    pub ownership_epoch: u64,
    pub predecessor_head: String,
    pub predecessor: u64,
    pub revision: u64,
    pub checkpoint: String,
    pub inventory: String,
    pub candidate_head: String,
    #[serde(deserialize_with = "Option::deserialize")]
    pub delta_root: Option<String>,
    pub acks: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
    pub operation: OperationId,
    pub inventory: String,
    pub manifest: String,
    pub offset: u64,
    pub version: u64,
    #[serde(deserialize_with = "Option::deserialize")]
    pub frontier: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub visited: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum Verification {
    Inventory(Progress),
    Walk(Progress),
    Verified { operation: OperationId, manifest: String, inventory: String, checkpoint: String },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Publication {
    pub checkpoint: Checkpoint,
    pub manifest: Manifest,
    pub cursor: Verification,
}

pub(in crate::registry::operation) fn commitment(value: &impl Serialize) -> Result<String, Error> {
    let value = serde_json::to_value(value).map_err(|_| Error::InvalidResponse)?;
    let bytes = transport::canonical(&value).map_err(|_| Error::InvalidResponse)?;
    if bytes.len() > 4096 {
        return Err(Error::InvalidResponse);
    }
    Ok(digest(&bytes))
}

impl Operation<'_> {
    /// Discover the prepared candidate from the pending header's checkpoint.
    /// `None` means the checkpoint froze but preparation has not committed.
    pub async fn prepared_manifest(
        &self,
        checkpoint: &str,
        request: OperationId,
    ) -> Result<Option<String>, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Prepared {
            checkpoint: String,
            #[serde(deserialize_with = "Option::deserialize")]
            manifest: Option<String>,
        }
        let reply: Prepared =
            self.send(self.recovery("prepared"), request, json!({"checkpoint":checkpoint})).await?;
        if reply.checkpoint != checkpoint || !hash(checkpoint) || !valid_roots(&[&reply.manifest]) {
            return Err(Error::InvalidResponse);
        }
        Ok(reply.manifest)
    }

    /// Read the pinned preparation, without advancing verification or installing a head.
    pub async fn recover_publication(
        &self,
        manifest: &str,
        request: OperationId,
    ) -> Result<Publication, Error> {
        let reply: Publication =
            self.send(self.recovery("publication"), request, json!({"manifest":manifest})).await?;
        self.check_preparation(&reply.checkpoint, &reply.manifest)?;
        if commitment(&reply.manifest)? != manifest {
            return Err(Error::InvalidResponse);
        }
        reply.cursor.check(&reply.manifest, manifest)?;
        Ok(reply)
    }

    pub(in crate::registry::operation) fn check_checkpoint(
        &self,
        ck: &Checkpoint,
    ) -> Result<(), Error> {
        self.client.check_store(ck.store)?;
        if ck.stage != self.grant.stage
            || ck.operation != self.open.operation
            || ck.binding_generation != self.grant.binding_generation
            || ck.graph_generation != self.grant.graph_generation
            || !self.valid_membership(ck.membership_generation)
            || ck.predecessor_head != self.open.predecessor
            || !valid_capacity(&ck.capacity, self.open.requested_capacity)
            || !valid_roots(&[
                &ck.dirty.root,
                &ck.plan_root,
                &ck.journal_root,
                &ck.obligations_root,
                &ck.resolution_root,
                &ck.affected,
                &ck.availability,
                &ck.evidence_root,
            ])
            || (ck.result == CheckpointResult::Partial) != ck.obligations_root.is_some()
            || (ck.result == CheckpointResult::Partial && ck.availability.is_none())
        {
            return Err(Error::InvalidResponse);
        }
        Ok(())
    }

    pub(in crate::registry::operation) fn check_preparation(
        &self,
        ck: &Checkpoint,
        m: &Manifest,
    ) -> Result<(), Error> {
        self.check_checkpoint(ck)?;
        if commitment(ck)? != m.checkpoint
            || m.ownership_epoch != ck.ownership_epoch
            || m.membership_generation != ck.membership_generation
        {
            return Err(Error::InvalidResponse);
        }
        self.check_manifest(m)
    }

    pub(in crate::registry::operation) fn check_manifest(&self, m: &Manifest) -> Result<(), Error> {
        let acks: &[&str] =
            if m.delta_root.is_some() { &["stage", "registry"] } else { &["stage"] };
        if m.operation != self.open.operation
            || m.stage != self.grant.stage
            || m.predecessor_head != self.open.predecessor
            || !self.valid_membership(m.membership_generation)
            || !valid_roots(&[&m.delta_root])
            || !hash(&m.checkpoint)
            || m.predecessor >= MAX_COUNTER
            || m.revision != m.predecessor + 1
            || !hash(&m.inventory)
            || !hash(&m.candidate_head)
            || m.acks != acks
        {
            return Err(Error::InvalidResponse);
        }
        Ok(())
    }
}

impl Verification {
    pub(in crate::registry::operation) fn check(
        &self,
        m: &Manifest,
        manifest: &str,
    ) -> Result<(), Error> {
        let valid = match self {
            Verification::Inventory(p) | Verification::Walk(p) => {
                p.operation == m.operation
                    && p.manifest == manifest
                    && p.inventory == m.inventory
                    && p.offset <= MAX_COUNTER
                    && p.version <= MAX_COUNTER
                    && (p.offset == 0) == p.visited.is_none()
                    && (!matches!(self, Self::Inventory(_))
                        || (p.offset == 0 && p.frontier.is_some()))
                    && valid_roots(&[&p.frontier, &p.visited])
            }
            Verification::Verified { operation, manifest: id, inventory, checkpoint } => {
                *operation == m.operation
                    && id == manifest
                    && *inventory == m.inventory
                    && *checkpoint == m.checkpoint
            }
        };
        if !valid {
            return Err(Error::InvalidResponse);
        }
        Ok(())
    }
}
