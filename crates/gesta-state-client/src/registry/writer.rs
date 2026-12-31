use super::{Error, RegistryClient};
use gesta_iac::identity::{OperationId, StageId, StoreId};
use gesta_iac::record::{MAX_COUNTER, transport::canonical};
use gesta_iac::registry::{Error as Refusal, Grant, Lease};
use gesta_state::http::{LEASE_HEADER, Method, REQUEST_HEADER, Request};
use serde::Deserialize;
use serde_json::{Value, json};

// Grant's decoder checks counter bounds, explicit operation and mode consistency.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Granted {
    Grant(Grant),
}

#[derive(Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
enum Closed {
    Closed { writer_generation: u64 },
}

fn command(
    stage: StageId,
    suffix: &str,
    request: OperationId,
    args: Value,
) -> Result<Request, Error> {
    Ok(Request::new(Method::Post, format!("/v2/stages/{stage}/lease{suffix}"))
        .header(REQUEST_HEADER, request.to_string())
        .header("content-type", "application/json")
        .body(canonical(&args).map_err(|_| Refusal::BadRequest)?))
}

fn validate_ttl(ttl_ms: u64) -> Result<(), Error> {
    if !(1_000..=600_000).contains(&ttl_ms) {
        return Err(Refusal::BadRequest.into());
    }
    Ok(())
}

impl RegistryClient {
    /// Retry with the same request id, nonce and arguments after a lost response.
    /// A recovery-only grant permits only recovery of its named operation.
    pub async fn acquire(
        &self,
        stage: StageId,
        lease: &Lease,
        request: OperationId,
    ) -> Result<Grant, Error> {
        self.check_store(lease.store)?;
        validate_ttl(lease.ttl_ms)?;
        if lease.holder.trim().is_empty() || lease.holder.chars().any(char::is_control) {
            return Err(Refusal::BadRequest.into());
        }
        let Granted::Grant(grant) =
            self.request(command(stage, "", request, json!(lease))?).await?;
        if grant.store != lease.store
            || grant.stage != stage
            || grant.holder != lease.holder
            || grant.nonce != lease.nonce
            || grant.binding_generation != lease.binding_generation
            || grant.membership_generation != lease.membership_generation
            || grant.graph_generation != lease.graph_generation
            || grant.binding_generation == 0
            || grant.membership_generation == 0
            || grant.graph_generation == 0
            || !(1..=grant.writer_generation).contains(&grant.token)
            || grant.expires_ms < lease.ttl_ms
        {
            return Err(Error::InvalidResponse);
        }
        Ok(grant)
    }

    /// Stop writes on failure. Retry the same request with the pre-renewal grant.
    pub async fn renew(
        &self,
        grant: &Grant,
        ttl_ms: u64,
        request: OperationId,
    ) -> Result<Grant, Error> {
        self.check_store(grant.store)?;
        validate_ttl(ttl_ms)?;
        let req = command(grant.stage, "/renew", request, json!({"grant":grant, "ttl_ms":ttl_ms}))?
            .header(LEASE_HEADER, grant.token.to_string());
        let Granted::Grant(mut renewed) = self.request(req).await?;
        // Only expiry may change. The server had to sample its clock before the old deadline.
        let expiry = std::mem::replace(&mut renewed.expires_ms, grant.expires_ms);
        if renewed != *grant
            || expiry <= grant.expires_ms
            || expiry < ttl_ms
            || expiry - ttl_ms >= grant.expires_ms
        {
            return Err(Error::InvalidResponse);
        }
        renewed.expires_ms = expiry;
        Ok(renewed)
    }

    /// Release the exact current grant and return the generation that fenced it.
    pub async fn release(&self, grant: &Grant, request: OperationId) -> Result<u64, Error> {
        self.check_store(grant.store)?;
        let req = command(grant.stage, "/release", request, json!({"grant":grant}))?
            .header(LEASE_HEADER, grant.token.to_string());
        self.close_writer(req, grant.writer_generation).await
    }

    /// Fence only the observed generation. A delayed break must not close its successor.
    pub async fn break_writer(
        &self,
        store: StoreId,
        stage: StageId,
        expected_writer_generation: u64,
        request: OperationId,
    ) -> Result<u64, Error> {
        self.check_store(store)?;
        let args = json!({"store":store, "expected_writer_generation":expected_writer_generation});
        self.close_writer(command(stage, "/break", request, args)?, expected_writer_generation)
            .await
    }

    async fn close_writer(&self, req: Request, expected: u64) -> Result<u64, Error> {
        let Closed::Closed { writer_generation } = self.request(req).await?;
        if !(1..MAX_COUNTER).contains(&expected) || writer_generation != expected + 1 {
            return Err(Error::InvalidResponse);
        }
        Ok(writer_generation)
    }
}
