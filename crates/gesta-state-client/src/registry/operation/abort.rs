use super::*;

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AbortReceipt {
    pub operation: OperationId,
    pub stage: StageId,
    pub head: String,
}

#[derive(Debug)]
pub enum AbortStatus<'a> {
    /// The service closed admission and retired the claims. Credit the reservation next.
    Aborting { operation: OperationId, capacity: CapacityId },
    /// An uncharged opening closed immediately, or a retry recovered the terminal receipt.
    Aborted(Resumed<'a, AbortReceipt>),
}

#[derive(Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
enum Reply {
    Aborting { operation: OperationId },
    Released { operation: OperationId },
    Aborted(AbortReceipt),
}

impl<'a> Operation<'a> {
    fn aborted(&self, reply: Reply) -> Result<AbortReceipt, Error> {
        let Reply::Aborted(receipt) = reply else { return Err(Error::InvalidResponse) };
        if receipt.operation != self.open.operation
            || receipt.stage != self.grant.stage
            || receipt.head != self.open.predecessor
            || !hash(&receipt.head)
        {
            return Err(Error::InvalidResponse);
        }
        Ok(receipt)
    }

    async fn begin_abort(
        &self,
        body: Value,
        request: OperationId,
    ) -> Result<AbortStatus<'a>, Error> {
        match self.post("abort", request, body).await? {
            Reply::Aborting { operation } if operation == self.open.operation => {
                Ok(AbortStatus::Aborting { operation, capacity: self.open.requested_capacity })
            }
            reply => Ok(AbortStatus::Aborted(self.resumed(self.aborted(reply)?))),
        }
    }

    /// Close admission against the opening predecessor. The service, not the caller,
    /// proves no external effect and retires only this operation's provisional ids.
    pub async fn abort(&self, request: OperationId) -> Result<AbortStatus<'a>, Error> {
        self.begin_abort(json!({"predecessor":self.open.predecessor}), request).await
    }

    /// Arbitrate against an exact prepared candidate. A decision wins irreversibly.
    pub async fn abort_prepared(
        &self,
        manifest: &Manifest,
        request: OperationId,
    ) -> Result<AbortStatus<'a>, Error> {
        self.begin_abort(json!({"manifest":self.manifest_id(manifest)?}), request).await
    }

    /// Drive both credits. A lost response is not permission to finish: replay it.
    pub async fn release_abort(&self, request: OperationId) -> Result<(), Error> {
        match self
            .post("abort/release", request, json!({"id":self.open.requested_capacity}))
            .await?
        {
            Reply::Released { operation } if operation == self.open.operation => Ok(()),
            _ => Err(Error::InvalidResponse),
        }
    }

    /// Replay with the original grant until the service confirms cleanup and promotion.
    pub async fn finish_abort(
        &self,
        request: OperationId,
    ) -> Result<Resumed<'a, AbortReceipt>, Error> {
        let reply = self.post("abort/finish", request, json!({})).await?;
        Ok(self.resumed(self.aborted(reply)?))
    }

    /// Observe a terminal abort without a lease. This cannot promote a recovery writer.
    pub async fn abort_result(&self) -> Result<AbortReceipt, Error> {
        self.aborted(self.terminal().await?)
    }
}
