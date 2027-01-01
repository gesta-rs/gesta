use super::*;
use gesta_iac::{
    dispatch, ownership::Owner, record::RecordKey, registered::Snapshot, reservation::Row,
};
use std::collections::{BTreeMap, BTreeSet};

/// A detached planning sample, not a live capability. The operation must still
/// compare the predecessor and acquire a writer before touching a provider.
pub struct PlanningSample {
    binding: StageBinding,
    membership: u64,
    pin: ReadPin,
    head: Value,
    objects: BTreeMap<String, Vec<u8>>,
    rows: Vec<(Row, Owner)>,
}
impl PlanningSample {
    pub(in crate::registry) fn into_pin(self) -> ReadPin {
        self.pin
    }
    pub fn pin(&self) -> &ReadPin {
        &self.pin
    }
    pub fn head(&self) -> &Value {
        &self.head
    }
    pub fn read(&self, id: &str) -> Result<Vec<u8>, dispatch::Error> {
        self.objects.get(id).cloned().ok_or(dispatch::Error::MissingObject)
    }
    pub fn snapshot(&self, key: &RecordKey<'_>) -> Result<Snapshot, Error> {
        Ok(Snapshot::from_pinned(
            &self.binding,
            self.membership,
            &self.pin,
            &self.head,
            self.rows.iter().cloned(),
            key,
            |id| self.read(id),
        )?)
    }
}
fn request() -> Result<OperationId, Error> {
    OperationId::candidate().map_err(|_| Refusal::Io.into())
}
impl RegistryClient {
    /// Sample the complete declaration and evidence graph under one planning pin.
    /// Release on both success and refusal. Never join results across revisions.
    pub async fn planning_sample(
        &self,
        binding: &StageBinding,
        revision: u64,
        now: impl Fn() -> u64,
    ) -> Result<PlanningSample, Error> {
        self.sample_at(binding, Some(revision), now).await
    }

    /// Discover the current revision in the pin transaction. All later reads
    /// name that revision, even when a writer publishes before collection ends.
    pub async fn current_sample(
        &self,
        binding: &StageBinding,
        now: impl Fn() -> u64,
    ) -> Result<PlanningSample, Error> {
        self.sample_at(binding, None, now).await
    }

    async fn sample_at(
        &self,
        binding: &StageBinding,
        revision: Option<u64>,
        now: impl Fn() -> u64,
    ) -> Result<PlanningSample, Error> {
        let (resolved, membership) = self.resolve(binding.stage()).await?;
        if &resolved != binding {
            return Err(Refusal::StaleBinding.into());
        }
        let release = request()?;
        let pin = self
            .pin(
                binding,
                revision,
                PinId::candidate().map_err(|_| Refusal::Io)?,
                &now,
                request()?,
                "planning",
            )
            .await?;
        let result = pin.collect(binding, membership, now).await;
        let released = pin.release(release).await;
        let sample = result?;
        released?;
        Ok(sample)
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    head: String,
    declaration: Row,
    owner: Owner,
}
impl ResourcePin<'_> {
    async fn collect(
        &self,
        binding: &StageBinding,
        membership: u64,
        now: impl Fn() -> u64,
    ) -> Result<PlanningSample, Error> {
        if self.snapshot.dirty.root.is_some() {
            return Err(Refusal::Recovery.into());
        }
        let head = self.head(now()).await?;
        let roots = &head.roots;
        let mut objects = BTreeMap::new();
        let mut rows = Vec::new();
        for (kind, root, version) in [
            ("pages", &roots.resources, Some("versions")),
            ("planning/ownership", &roots.ownership, None),
            ("planning/evidence_index", &roots.evidence, Some("planning/evidence")),
            ("planning/availability", &roots.availability, None),
        ] {
            let Some(root) = root else { continue };
            let mut seen = BTreeSet::new();
            let mut stack = vec![(root.clone(), 1)];
            while let Some((id, depth)) = stack.pop() {
                if depth > 16 || !seen.insert(id.clone()) {
                    return Err(Error::InvalidResponse);
                }
                let page: Value = self.object(kind, &id, PAGE_BYTES, now()).await?;
                objects
                    .insert(id, transport::canonical(&page).map_err(|_| Error::InvalidResponse)?);
                match page.get("kind").and_then(Value::as_str) {
                    Some("branch") => {
                        let children = page
                            .get("children")
                            .and_then(Value::as_array)
                            .ok_or(Error::InvalidResponse)?;
                        if !(1..=256).contains(&children.len()) {
                            return Err(Error::InvalidResponse);
                        }
                        for child in children.iter().rev() {
                            stack.push((
                                child
                                    .get("page")
                                    .ok_or(Error::InvalidResponse)?
                                    .as_str()
                                    .filter(|id| hash(id))
                                    .ok_or(Error::InvalidResponse)?
                                    .into(),
                                depth + 1,
                            ));
                        }
                    }
                    Some("leaf") => {
                        let entries = page
                            .get("entries")
                            .and_then(Value::as_array)
                            .ok_or(Error::InvalidResponse)?;
                        if !(1..=256).contains(&entries.len()) {
                            return Err(Error::InvalidResponse);
                        }
                        let Some(path) = version else { continue };
                        for entry in entries {
                            let slot = Version::deserialize(
                                entry.get("value").ok_or(Error::InvalidResponse)?,
                            )
                            .map_err(|_| Error::InvalidResponse)?;
                            let frame = self.payload(path, &slot, now()).await?;
                            objects.insert(slot.version, frame);
                            if kind == "pages" {
                                let resource: ResourceId = ResourceId::deserialize(
                                    entry.get("key").ok_or(Error::InvalidResponse)?,
                                )
                                .map_err(|_| Error::InvalidResponse)?;
                                let req = Request::new(
                                    Method::Get,
                                    format!(
                                        "/v2/stages/{}/planning/declarations/{resource}",
                                        binding.stage()
                                    ),
                                )
                                .query("pin", self.snapshot.id);
                                let reply: Declaration = self.client.request(req).await?;
                                if reply.head != self.snapshot.head
                                    || reply.declaration.resource() != resource
                                    || reply.owner.resource() != resource
                                {
                                    return Err(Error::InvalidResponse);
                                }
                                rows.push((reply.declaration, reply.owner));
                            }
                        }
                    }
                    _ => return Err(Error::InvalidResponse),
                }
            }
        }
        if now() >= self.snapshot.expires_ms {
            return Err(Refusal::Restart.into());
        }
        Ok(PlanningSample {
            binding: binding.clone(),
            membership,
            pin: self.snapshot.clone(),
            head: serde_json::to_value(head).map_err(|_| Error::InvalidResponse)?,
            objects,
            rows,
        })
    }
}
