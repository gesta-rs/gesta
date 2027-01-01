use super::*;
mod apply;

use gesta_iac::{
    Providers,
    capacity::Costs,
    dispatch::{JournalWrite, VerifiedJournal},
    registered::{Deployment, RemoteCheckpoint, Upload},
    reservation::Row,
};

fn request() -> Result<OperationId, Error> {
    OperationId::candidate().map_err(|_| Refusal::Io.into())
}

impl<'a> Operation<'a> {
    /// Finish the staged checkpoint, including any interrupted verification,
    /// ownership transfer and capacity refund. Keep both arguments until success.
    /// A lost promotion reply is retried through resume, never inferred from a GET.
    pub async fn finish_publication(
        &self,
        checkpoint: &Checkpoint,
        manifest: &Manifest,
    ) -> Result<Resumed<'a>, Error> {
        self.check_preparation(checkpoint, manifest).map_err(|_| Refusal::BadRequest)?;
        let finished = match self.result(manifest).await {
            Ok(receipt) if self.grant.mode == Mode::Active => self.resumed(receipt),
            Ok(_) => self.resume(manifest, request()?).await?,
            Err(Error::NotFound) => {
                let mut cursor = self.prepare(checkpoint, manifest, request()?).await?;
                while !matches!(cursor, Verification::Verified { .. }) {
                    cursor = self.verify(manifest, &cursor, 4, request()?).await?;
                }
                if manifest.delta_root.is_none() && self.grant.mode == Mode::Active {
                    self.resumed(self.swap(manifest, request()?).await?)
                } else {
                    self.resume(manifest, request()?).await?
                }
            }
            Err(e) => return Err(e),
        };
        let active = self.client.operation(self.grant.stage, &finished.grant, self.open)?;
        if let ReleaseStatus::Releasing(_) = active.begin_capacity_release(request()?).await? {
            active.release_capacity(request()?).await?;
        }
        Ok(finished)
    }
}

enum Target<'a> {
    Create(&'a Providers, &'a Row),
    Existing(&'a gesta_iac::registered::Batch<'a>),
}

enum Permit {
    Insert,
    Admit,
}

impl Operation<'_> {
    /// Read one journal root, authenticate every settled dispatch and re-observe
    /// current ownership. Keep the returned bytes until publication is prepared.
    pub async fn recover_candidate<'a>(
        &'a self,
        deployment: &'a Deployment<'_>,
        key: &'a gesta_iac::record::RecordKey<'a>,
        obligations: Option<gesta_iac::dispatch::ObligationUpdate>,
        read: &'a dyn Fn(&str) -> Result<Vec<u8>, gesta_iac::dispatch::Error>,
    ) -> Result<gesta_iac::registered::Checkpoint<'a>, Error> {
        let Header::Charged(header) = self.recover_header(request()?).await? else {
            return Err(Error::NotAdmitted);
        };
        let approvals = deployment.batch().approvals();
        if deployment.opening() != self.open
            || header.capacity != deployment.reservation()
            || header.plan_root.as_deref() != approvals.plan().root()
        {
            return Err(Error::InvalidObject);
        }
        let base = transport::parse(deployment.batch().basis().head())
            .map_err(|_| Error::InvalidObject)?;
        let revision = base.get("revision").and_then(Value::as_u64).ok_or(Error::InvalidObject)?;
        let journals = self.load_journals(deployment, &header, revision).await?;
        self.candidate(deployment, key, header, journals, obligations, read).await
    }

    async fn load_journals(
        &self,
        deployment: &Deployment<'_>,
        header: &ChargedHeader,
        revision: u64,
    ) -> Result<apply::Journals, Error> {
        use gesta_iac::dispatch::Snapshot;
        let approvals = deployment.batch().approvals();
        let mut journals = std::collections::BTreeMap::new();
        if let Some(root) = &header.journal_root {
            let mut cursor = None;
            loop {
                let page = self
                    .recover_journal_page(root, revision, 256, cursor.as_deref(), request()?)
                    .await?;
                for entry in page.entries {
                    let id = entry.dispatch;
                    let intent = approvals.intent(id).ok_or(Error::InvalidResponse)?;
                    let (stored, admitted) = self.read_attempt(root, &entry, request()?).await?;
                    if journals
                        .insert(
                            id,
                            Snapshot {
                                entry,
                                frame: stored.frame,
                                intent: intent.into(),
                                admitted,
                                attempt: u64::from(admitted),
                                not_applied_final: false,
                            },
                        )
                        .is_some()
                    {
                        return Err(Error::InvalidResponse);
                    }
                }
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }
        }
        if gesta_iac::dispatch::journal_root(journals.values().map(|s| &s.entry))
            .map_err(Refusal::Dispatch)?
            != header.journal_root
        {
            return Err(Error::InvalidResponse);
        }
        Ok(journals)
    }

    async fn candidate<'a>(
        &'a self,
        deployment: &'a Deployment<'_>,
        key: &'a gesta_iac::record::RecordKey<'a>,
        header: ChargedHeader,
        journals: apply::Journals,
        obligations: Option<gesta_iac::dispatch::ObligationUpdate>,
        read: &'a dyn Fn(&str) -> Result<Vec<u8>, gesta_iac::dispatch::Error>,
    ) -> Result<gesta_iac::registered::Checkpoint<'a>, Error> {
        use gesta_iac::dispatch::Roots;
        deployment
            .checkpoint_remote(RemoteCheckpoint {
                grant: self.grant,
                key,
                roots: Roots {
                    dirty: header.dirty,
                    journal_root: header.journal_root,
                    obligations_root: header.obligations_root,
                    resolution_root: header.resolution_root,
                },
                obligations,
                journals,
                read,
            })
            .await
            .map_err(|e| match e {
                gesta_iac::registered::Error::Registry(r) => r.into(),
                gesta_iac::registered::Error::Dispatch(d) => Refusal::Dispatch(d).into(),
                _ => Error::InvalidObject,
            })
    }

    /// Stage immutable content before freezing the exact checkpoint it supports.
    /// Replay with the same candidate on reply loss. After prepare, use recovery.
    pub async fn stage_candidate(
        &self,
        candidate: &gesta_iac::registered::Checkpoint<'_>,
    ) -> Result<(Checkpoint, Manifest), Error> {
        use gesta_iac::registry::verification::Role;
        let checkpoint =
            serde_json::from_slice(candidate.header()).map_err(|_| Error::InvalidObject)?;
        let manifest =
            serde_json::from_slice(candidate.manifest()).map_err(|_| Error::InvalidObject)?;
        self.check_preparation(&checkpoint, &manifest).map_err(|_| Error::InvalidObject)?;
        for upload in candidate.uploads().map_err(|_| Error::InvalidObject)? {
            match upload {
                Upload::Resource(frame) => {
                    self.stage_version(VersionKind::Resource, frame, request()?).await?;
                }
                Upload::Evidence(frame) => {
                    self.stage_version(VersionKind::Evidence, frame, request()?).await?;
                }
                Upload::Object(role, bytes) => {
                    let kind = match role {
                        Role::Resources => ObjectKind::Resources,
                        Role::Ownership => ObjectKind::Ownership,
                        Role::Availability => ObjectKind::Availability,
                        Role::Evidence => ObjectKind::EvidenceIndex,
                        Role::Delta => ObjectKind::OwnerDelta,
                        Role::Affected => ObjectKind::Affected,
                        Role::Inventory => ObjectKind::Inventory,
                        Role::Head => ObjectKind::Head,
                        Role::Checkpoint => return Err(Error::InvalidObject),
                    };
                    self.stage_object(
                        kind,
                        transport::parse(bytes).map_err(|_| Error::InvalidObject)?,
                        request()?,
                    )
                    .await?;
                }
            }
        }
        self.checkpoint(&checkpoint, request()?).await?;
        Ok((checkpoint, manifest))
    }

    /// An active writer inserts a fresh pending record. A successor can only
    /// admit the exact pending version. Pass `None` to observe an admitted call.
    /// Never report an effect as settled until its conditional write succeeds.
    pub async fn dispatch_create(
        &self,
        providers: &Providers,
        row: &Row,
        journal: &VerifiedJournal<'_>,
        pending: Option<(&[u8], u64)>,
    ) -> Result<Outcome, Error> {
        Ok(self
            .drive(
                Target::Create(providers, row),
                journal,
                pending.map(|(frame, generation)| (frame, generation, self.permit())),
            )
            .await?
            .0)
    }

    /// Verify the predecessor evidence and observe the exact copy before an
    /// update, cleanup, deletion or replacement. `None` only observes an attempt.
    pub async fn dispatch_existing(
        &self,
        batch: &gesta_iac::registered::Batch<'_>,
        journal: &VerifiedJournal<'_>,
        pending: Option<(&[u8], u64)>,
    ) -> Result<Outcome, Error> {
        if batch.predecessor().head != self.open.predecessor {
            return Err(Error::InvalidObject);
        }
        Ok(self
            .drive(
                Target::Existing(batch),
                journal,
                pending.map(|(frame, generation)| (frame, generation, self.permit())),
            )
            .await?
            .0)
    }

    fn permit(&self) -> Permit {
        match self.grant.mode {
            Mode::Active => Permit::Insert,
            Mode::RecoveryOnly => Permit::Admit,
        }
    }

    async fn drive(
        &self,
        target: Target<'_>,
        journal: &VerifiedJournal<'_>,
        pending: Option<(&[u8], u64, Permit)>,
    ) -> Result<(Outcome, Option<Vec<u8>>), Error> {
        let resolution = if journal.reduced().map_err(Refusal::Dispatch)? {
            let Header::Charged(header) = self.recover_header(request()?).await? else {
                return Err(Error::NotAdmitted);
            };
            Some(header.resolution_root.ok_or(Error::InvalidObject)?)
        } else {
            None
        };
        let entry = journal.entry();
        if entry.stage != self.grant.stage || entry.operation != self.open.operation {
            return Err(Error::InvalidObject);
        }
        let result = if let Some((frame, generation, admission)) = pending {
            if entry.version != digest(frame) || entry.length != frame.len() as u64 {
                return Err(Error::InvalidObject);
            }
            let mutation = JournalMutation {
                resource: entry.resource,
                dispatch: entry.dispatch,
                outcome: Outcome::Pending,
                write: JournalWrite { frame, expected: None, dirty_generation: Some(generation) },
                resolution_root: resolution.as_deref(),
            };
            let id = request()?;
            let mut refusal = None;
            let permit = async {
                refusal = match admission {
                    Permit::Insert => self.start_dispatch(&mutation, id).await.err(),
                    Permit::Admit => self.admit_dispatch(&mutation, id).await.err(),
                };
                refusal.is_none()
            };
            let result = match target {
                Target::Create(providers, row) => {
                    journal.start_create(providers, row, permit).await
                }
                Target::Existing(batch) => {
                    journal.dispatch_existing(batch, self.grant, Some(Box::pin(permit))).await
                }
            };
            if let Some(e) = refusal {
                return Err(e);
            }
            result?
        } else {
            let Header::Charged(header) = self.recover_header(request()?).await? else {
                return Err(Error::NotAdmitted);
            };
            let root = header.journal_root.ok_or(Error::NotAdmitted)?;
            if !self.read_attempt(&root, entry, request()?).await?.1 {
                return Err(Error::NotAdmitted);
            }
            match target {
                Target::Create(providers, row) => journal.recover_create(providers, row).await?,
                Target::Existing(batch) => {
                    journal.dispatch_existing(batch, self.grant, None).await?
                }
            }
        };
        let outcome = match result.outcome.as_str() {
            "observed" => Outcome::Observed,
            "deleted" => Outcome::Deleted,
            "deleted_prior" => Outcome::DeletedPrior,
            "failed" => Outcome::Failed,
            "unknown" => Outcome::Unknown,
            _ => return Err(Error::JournalOutcome),
        };
        if let Some(frame) = &result.frame {
            self.record_journal(
                &JournalMutation {
                    resource: entry.resource,
                    dispatch: entry.dispatch,
                    outcome,
                    write: JournalWrite {
                        frame,
                        expected: Some(&entry.version),
                        dirty_generation: None,
                    },
                    resolution_root: resolution.as_deref(),
                },
                request()?,
            )
            .await?;
        }
        Ok((outcome, result.frame))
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
