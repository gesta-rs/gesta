use super::*;
use std::borrow::Cow;

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PublicationReceipt {
    pub stage: StageId,
    pub operation: OperationId,
    pub manifest: String,
    pub revision: u64,
}

impl PublicationReceipt {
    fn check(&self, m: &Manifest, id: &str) -> Result<(), Error> {
        if self.stage != m.stage
            || self.operation != m.operation
            || self.manifest != id
            || self.revision != m.revision
        {
            return Err(Error::InvalidResponse);
        }
        Ok(())
    }
}

/// A late decision request can observe the terminal receipt. Neither response promotes a grant.
#[derive(Debug, PartialEq, Eq)]
pub enum Decision {
    Decided { gate_sequence: u64 },
    Completed(PublicationReceipt),
}

#[derive(Debug, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
enum Gate {
    Decided {
        stage: StageId,
        operation: OperationId,
        manifest: String,
        revision: u64,
        gate_sequence: u64,
    },
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum DecisionReply {
    Gate(Gate),
    Completed(PublicationReceipt),
}

/// Only a validated terminal transition confirms promotion, not a receipt lookup.
#[derive(Debug)]
pub struct Resumed<'a, R = PublicationReceipt> {
    pub receipt: R,
    pub grant: Cow<'a, Grant>,
}

impl<'a> Operation<'a> {
    pub async fn checkpoint(
        &self,
        checkpoint: &Checkpoint,
        request: OperationId,
    ) -> Result<String, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Reply {
            checkpoint: String,
        }
        self.check_checkpoint(checkpoint).map_err(|_| Refusal::BadRequest)?;
        let expected = commitment(checkpoint).map_err(|_| Refusal::BadRequest)?;
        let reply: Reply = self
            .post(
                "checkpoint",
                request,
                json!({"checkpoint":checkpoint,"expected_journal":checkpoint.journal_root}),
            )
            .await?;
        if reply.checkpoint != expected {
            return Err(Error::InvalidResponse);
        }
        Ok(reply.checkpoint)
    }

    /// Preparation carries its operation only inside the signed-off checkpoint and manifest.
    pub async fn prepare(
        &self,
        checkpoint: &Checkpoint,
        manifest: &Manifest,
        request: OperationId,
    ) -> Result<Verification, Error> {
        self.check_preparation(checkpoint, manifest).map_err(|_| Refusal::BadRequest)?;
        let id = commitment(manifest).map_err(|_| Refusal::BadRequest)?;
        let req = Request::new(Method::Post, format!("/v2/stages/{}/prepare", self.grant.stage));
        let reply: Verification =
            self.send(req, request, json!({"checkpoint":checkpoint,"manifest":manifest})).await?;
        reply.check(manifest, &id)?;
        Ok(reply)
    }

    pub(super) fn manifest_id(&self, manifest: &Manifest) -> Result<String, Error> {
        self.check_manifest(manifest)
            .and_then(|()| commitment(manifest))
            .map_err(|_| Refusal::BadRequest.into())
    }

    /// Advance only the observed cursor. A retry after reply loss uses the same request id.
    pub async fn verify(
        &self,
        manifest: &Manifest,
        cursor: &Verification,
        limit: u64,
        request: OperationId,
    ) -> Result<Verification, Error> {
        if !(1..=4).contains(&limit) {
            return Err(Refusal::InvalidLimit.into());
        }
        let id = self.manifest_id(manifest)?;
        cursor.check(manifest, &id).map_err(|_| Refusal::BadRequest)?;
        let (Verification::Inventory(prior) | Verification::Walk(prior)) = cursor else {
            return Err(Error::Completed);
        };
        let reply: Verification = self
            .post(
                "verify",
                request,
                json!({"manifest":id,"expected_version":prior.version,"limit":limit}),
            )
            .await?;
        reply.check(manifest, &id)?;
        if let Verification::Inventory(next) | Verification::Walk(next) = &reply
            && (next.version != prior.version + 1
                || !(prior.offset..=prior.offset + limit).contains(&next.offset)
                || (matches!(cursor, Verification::Walk(_))
                    && matches!(reply, Verification::Inventory(_))))
        {
            return Err(Error::InvalidResponse);
        }
        Ok(reply)
    }

    pub async fn decide(
        &self,
        manifest: &Manifest,
        request: OperationId,
    ) -> Result<Decision, Error> {
        let id = self.manifest_id(manifest)?;
        if manifest.delta_root.is_none() {
            return Err(Error::WrongAuthority);
        }
        match self.post("decide", request, json!({"manifest":id})).await? {
            DecisionReply::Gate(Gate::Decided {
                stage,
                operation,
                manifest: hash,
                revision,
                gate_sequence,
            }) => {
                if stage != manifest.stage
                    || operation != manifest.operation
                    || hash != id
                    || revision != manifest.revision
                    || !(1..MAX_COUNTER).contains(&gate_sequence)
                {
                    return Err(Error::InvalidResponse);
                }
                Ok(Decision::Decided { gate_sequence })
            }
            DecisionReply::Completed(receipt) => {
                receipt.check(manifest, &id)?;
                Ok(Decision::Completed(receipt))
            }
        }
    }

    async fn install(
        &self,
        path: &str,
        manifest: &Manifest,
        request: OperationId,
    ) -> Result<PublicationReceipt, Error> {
        let id = self.manifest_id(manifest)?;
        let receipt: PublicationReceipt = self.post(path, request, json!({"manifest":id})).await?;
        receipt.check(manifest, &id)?;
        Ok(receipt)
    }

    /// A stage-only publication has no ownership delta. Successors use resume instead.
    pub async fn swap(
        &self,
        manifest: &Manifest,
        request: OperationId,
    ) -> Result<PublicationReceipt, Error> {
        if manifest.delta_root.is_some() {
            return Err(Error::WrongAuthority);
        }
        if self.grant.mode == Mode::RecoveryOnly {
            return Err(Refusal::RecoveryOnly.into());
        }
        self.install("swap", manifest, request).await
    }

    /// Only a validated terminal resume confirms promotion. The fence, token and deadline
    /// stay unchanged. A lost or invalid reply leaves the original grant available for replay.
    pub async fn resume(
        &self,
        manifest: &Manifest,
        request: OperationId,
    ) -> Result<Resumed<'a>, Error> {
        let receipt = self.install("resume", manifest, request).await?;
        Ok(self.resumed(receipt))
    }

    pub(super) fn resumed<R>(&self, receipt: R) -> Resumed<'a, R> {
        let mut grant = Cow::Borrowed(self.grant);
        if self.grant.mode == Mode::RecoveryOnly {
            let active = grant.to_mut();
            active.mode = Mode::Active;
            active.operation = None;
        }
        Resumed { receipt, grant }
    }

    pub(super) async fn terminal<T: DeserializeOwned>(&self) -> Result<T, Error> {
        let path = format!("/v2/stages/{}/operations/{}", self.grant.stage, self.open.operation);
        self.client.request(Request::new(Method::Get, path)).await
    }

    /// Read the terminal receipt without a writer lease. This never confirms promotion.
    pub async fn result(&self, manifest: &Manifest) -> Result<PublicationReceipt, Error> {
        #[derive(Deserialize)]
        #[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
        enum Status {
            Completed { receipt: PublicationReceipt },
        }
        let id = self.manifest_id(manifest)?;
        let Status::Completed { receipt } = self.terminal().await?;
        receipt.check(manifest, &id)?;
        Ok(receipt)
    }
}
