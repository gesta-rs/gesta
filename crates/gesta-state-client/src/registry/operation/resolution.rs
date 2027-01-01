use super::*;
use gesta_iac::{
    dispatch::{InstanceRelease, ReleaseState, Resolution},
    identity::{DispatchId, InstanceId},
    ownership::Owner,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolutionEntry {
    pub key: DispatchId,
    pub value: Resolution,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolutionPage {
    pub entries: Vec<ResolutionEntry>,
    pub releases: Vec<InstanceRelease>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub next: Option<DispatchId>,
}

impl Operation<'_> {
    /// Hold the proposed physical identity while the prior owner stays active.
    pub async fn reserve_replacement(
        &self,
        expected: &Owner,
        instance: InstanceId,
        request: OperationId,
    ) -> Result<InstanceId, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Reserved {
            reserved: InstanceId,
        }
        if expected.stage() != self.grant.stage {
            return Err(Refusal::WrongStage.into());
        }
        if expected.instances().is_empty() || expected.instances().iter().any(|c| c.id == instance)
        {
            return Err(Refusal::BadRequest.into());
        }
        let reply: Reserved = self
            .post(
                "owners/reserve",
                request,
                json!({"expected":expected,"resource":expected.resource(),"instance":instance}),
            )
            .await?;
        if reply.reserved != instance {
            return Err(Error::InvalidResponse);
        }
        Ok(reply.reserved)
    }

    /// Record a provider-checked reduction. The release identifies the unused
    /// proposal, not the prior copy named by the effective action.
    pub async fn resolve_dispatch(
        &self,
        plan_root: &str,
        entry: &PlanEntry,
        resolution: &Resolution,
        expected_root: Option<&str>,
        request: OperationId,
    ) -> Result<InstanceRelease, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Resolved {
            root: String,
            release: InstanceRelease,
        }
        if !hash(plan_root)
            || expected_root.is_some_and(|root| !hash(root))
            || entry.value.action != PlanAction::ReplaceCreateFirst
            || resolution.instance == entry.value.instance
            || resolution.intent != entry.value.intent.version
            || !hash(&resolution.intent)
            || !matches!(
                (resolution.mode.as_str(), resolution.action.as_str()),
                ("reduced", "update") | ("satisfied", "noop")
            )
        {
            return Err(Refusal::BadRequest.into());
        }
        let Resolved{root,release}=self.post("resolve-dispatch",request,json!({"plan_root":plan_root,"expected_root":expected_root,"dispatch":entry.key,"resolution":resolution})).await?;
        if !hash(&root)
            || release.resolution_root != root
            || release.dispatch != entry.key
            || release.resource != entry.value.resource
            || release.operation != self.open.operation
            || release.intent != resolution.intent
            || release.instance != entry.value.instance
            || release.state != ReleaseState::Pending
        {
            return Err(Error::InvalidResponse);
        }
        Ok(release)
    }

    /// Ask the authorities to retire the proposal. A client cannot supply the
    /// registry's acknowledgment, even when recovering a lost reply.
    pub async fn resolve_release(
        &self,
        release: &InstanceRelease,
        request: OperationId,
    ) -> Result<(), Error> {
        if release.operation != self.open.operation {
            return Err(Refusal::WrongOperation.into());
        }
        if !hash(&release.resolution_root) {
            return Err(Refusal::BadRequest.into());
        }
        let reply: Released = self
            .post(
                "resolve-release",
                request,
                json!({"root":release.resolution_root,"instance":release.instance}),
            )
            .await?;
        if !reply.released {
            return Err(Error::InvalidResponse);
        }
        Ok(())
    }

    pub async fn recover_resolutions(
        &self,
        root: Option<&str>,
        after: Option<DispatchId>,
        limit: usize,
        request: OperationId,
    ) -> Result<ResolutionPage, Error> {
        if !(1..=256).contains(&limit) {
            return Err(Refusal::InvalidLimit.into());
        }
        if root.is_some_and(|s| !hash(s)) {
            return Err(Refusal::BadRequest.into());
        }
        let page: ResolutionPage = self
            .send(
                self.recovery("resolutions"),
                request,
                json!({"root":root,"after":after,"limit":limit}),
            )
            .await?;
        if page.entries.len() > limit || (root.is_none() && !page.entries.is_empty()) {
            return Err(Error::InvalidResponse);
        }
        let mut prior = after;
        let mut releases = page.releases.iter().peekable();
        for e in &page.entries {
            let value = &e.value;
            if prior.is_some_and(|k| k >= e.key) || !hash(&value.intent) {
                return Err(Error::InvalidResponse);
            }
            prior = Some(e.key);
            let required = match (value.mode.as_str(), value.action.as_str()) {
                ("reduced", "update") | ("satisfied", "noop") => true,
                ("approved" | "refused" | "blocked", _) => false,
                _ => return Err(Error::InvalidResponse),
            };
            if let Some(r) = releases.next_if(|r| r.dispatch == e.key) {
                if !(required || value.mode == "refused" && value.action == "update")
                    || r.operation != self.open.operation
                    || r.intent != value.intent
                    || r.instance == value.instance
                    || !hash(&r.resolution_root)
                    || r.state == ReleaseState::RegistryReleased
                {
                    return Err(Error::InvalidResponse);
                }
            } else if required {
                return Err(Error::InvalidResponse);
            }
        }
        if releases.next().is_some()
            || page.next.is_some() && (page.entries.is_empty() || page.next != prior)
        {
            return Err(Error::InvalidResponse);
        }
        Ok(page)
    }
}
