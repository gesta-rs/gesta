//! Historical resource reads. Every request keeps the original stage, revision and pin.
//! On `Restart`, discard the traversal instead of joining pages from different pins.

use super::{Error, Refusal, RegistryClient, hash, operation::Version};
use gesta_iac::{
    capacity::Dirty,
    identity::{OperationId, PinId, ResourceId, StageBinding, StageId},
    record::{MAX_COUNTER, MAX_FRAME, transport},
    registry::ReadPin,
};
use gesta_state::{
    http::{Method, REQUEST_HEADER, Request},
    v2::objects::digest,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

mod planning;
pub use planning::PlanningSample;

const PIN_MS: u64 = 60_000;
const PAGE_BYTES: usize = 65_536;

#[derive(Debug)]
pub struct ResourcePin<'a> {
    client: &'a RegistryClient,
    snapshot: ReadPin,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Head {
    pub stage: StageId,
    pub revision: u64,
    pub deployment: u64,
    pub ownership_epoch: u64,
    pub roots: Roots,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Roots {
    #[serde(deserialize_with = "Option::deserialize")]
    pub resources: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub ownership: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub evidence: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub availability: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResourcePage {
    Branch { children: Vec<Child> },
    Leaf { entries: Vec<Entry> },
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Child {
    pub first: ResourceId,
    pub page: String,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub key: ResourceId,
    pub value: Version,
}

fn valid_slot(slot: &Version) -> bool {
    (1..=MAX_FRAME as u64).contains(&slot.length) && hash(&slot.version)
}

fn command(stage: StageId, path: &str, request: OperationId, body: Value) -> Request {
    Request::new(Method::Post, format!("/v2/stages/{stage}/pins{path}"))
        .header(REQUEST_HEADER, request.to_string())
        .json(&body)
}

impl RegistryClient {
    /// Pin exactly this revision. Sample Unix milliseconds on receipt, not before
    /// the round trip: expiry is measured from the server's pin transaction.
    pub async fn pin_resources(
        &self,
        binding: &StageBinding,
        revision: u64,
        id: PinId,
        clock_ms: impl FnOnce() -> u64,
        request: OperationId,
    ) -> Result<ResourcePin<'_>, Error> {
        self.pin(binding, Some(revision), id, clock_ms, request, "resources").await
    }

    async fn pin(
        &self,
        binding: &StageBinding,
        revision: Option<u64>,
        id: PinId,
        clock_ms: impl FnOnce() -> u64,
        request: OperationId,
        filter: &str,
    ) -> Result<ResourcePin<'_>, Error> {
        #[derive(Deserialize)]
        #[serde(tag = "filter", rename_all = "snake_case")]
        enum Filter {
            Resources(ReadPin),
            Planning(ReadPin),
        }
        self.check_store(binding.store())?;
        if revision.is_some_and(|n| n > MAX_COUNTER) {
            return Err(Refusal::BadRequest.into());
        }
        let req = command(
            binding.stage(),
            "",
            request,
            json!({"id":id,"filter":filter,"revision":revision}),
        );
        let snapshot = match (filter, self.request(req).await?) {
            ("resources", Filter::Resources(pin)) | ("planning", Filter::Planning(pin)) => pin,
            _ => return Err(Error::InvalidResponse),
        };
        let now_ms = clock_ms();
        if snapshot.stage != binding.stage()
            || snapshot.id != id
            || snapshot.revision > MAX_COUNTER
            || revision.is_some_and(|r| snapshot.revision != r)
            || !hash(&snapshot.head)
            || snapshot.gate_sequence > MAX_COUNTER
            || snapshot.ownership_epoch > MAX_COUNTER
            || snapshot.dirty.generation > MAX_COUNTER
            || snapshot.expires_ms > MAX_COUNTER
            || snapshot.expires_ms > now_ms.saturating_add(PIN_MS)
            || snapshot.availability.as_deref().is_some_and(|s| !hash(s))
            || snapshot.dirty.root.as_deref().is_some_and(|s| !hash(s))
        {
            return Err(Error::InvalidResponse);
        }
        if snapshot.expires_ms <= now_ms {
            return Err(Refusal::Restart.into());
        }
        Ok(ResourcePin { client: self, snapshot })
    }
}

impl ResourcePin<'_> {
    pub fn snapshot(&self) -> &ReadPin {
        &self.snapshot
    }

    fn read(&self, kind: &str, id: &str, now_ms: u64) -> Result<Request, Error> {
        if now_ms >= self.snapshot.expires_ms {
            return Err(Refusal::Restart.into());
        }
        if !hash(id) {
            return Err(Refusal::BadRequest.into());
        }
        Ok(Request::new(Method::Get, format!("/v2/stages/{}/{kind}/{id}", self.snapshot.stage))
            .query("pin", self.snapshot.id))
    }

    async fn object<T: DeserializeOwned>(
        &self,
        kind: &str,
        id: &str,
        limit: usize,
        now_ms: u64,
    ) -> Result<T, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Reply {
            revision: u64,
            #[serde(deserialize_with = "Option::deserialize")]
            availability: Option<String>,
            dirty: Dirty,
            page: Value,
        }
        let bytes = self.client.request_body(self.read(kind, id, now_ms)?).await?;
        if bytes.len() > limit + 512 {
            return Err(Error::InvalidResponse);
        }
        let value = transport::parse(&bytes).map_err(|_| Error::InvalidResponse)?;
        let reply: Reply = serde_json::from_value(value).map_err(|_| Error::InvalidResponse)?;
        if reply.revision != self.snapshot.revision
            || reply.availability != self.snapshot.availability
            || reply.dirty != self.snapshot.dirty
            || !reply.page.is_object()
        {
            return Err(Error::InvalidResponse);
        }
        let page = transport::canonical(&reply.page).map_err(|_| Error::InvalidResponse)?;
        if page.len() > limit || digest(&page) != id {
            return Err(Error::InvalidResponse);
        }
        serde_json::from_value(reply.page).map_err(|_| Error::InvalidResponse)
    }

    pub async fn head(&self, now_ms: u64) -> Result<Head, Error> {
        let head: Head = self.object("pages", &self.snapshot.head, 4096, now_ms).await?;
        if head.stage != self.snapshot.stage
            || head.revision != self.snapshot.revision
            || head.ownership_epoch != self.snapshot.ownership_epoch
            || head.roots.availability != self.snapshot.availability
            || head.deployment > MAX_COUNTER
            || [&head.roots.resources, &head.roots.ownership, &head.roots.evidence]
                .into_iter()
                .any(|root| root.as_deref().is_some_and(|s| !hash(s)))
        {
            return Err(Error::InvalidResponse);
        }
        Ok(head)
    }

    pub async fn page(&self, id: &str, now_ms: u64) -> Result<ResourcePage, Error> {
        let page = self.object("pages", id, PAGE_BYTES, now_ms).await?;
        let valid = match &page {
            ResourcePage::Leaf { entries } => {
                (1..=256).contains(&entries.len())
                    && entries.is_sorted_by(|a, b| a.key < b.key)
                    && entries.iter().all(|entry| valid_slot(&entry.value))
            }
            ResourcePage::Branch { children } => {
                (1..=256).contains(&children.len())
                    && children.is_sorted_by(|a, b| a.first < b.first)
                    && children.iter().all(|child| hash(&child.page))
            }
        };
        if !valid {
            return Err(Error::InvalidResponse);
        }
        Ok(page)
    }

    /// Retrieve the exact stored frame for a resource slot. Authentication of sealed
    /// record contents still belongs to the engine.
    pub async fn version(&self, slot: &Version, now_ms: u64) -> Result<Vec<u8>, Error> {
        self.payload("versions", slot, now_ms).await
    }
    async fn payload(&self, kind: &str, slot: &Version, now_ms: u64) -> Result<Vec<u8>, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Payload<'a> {
            bytes: &'a str,
            revision: u64,
        }
        if !valid_slot(slot) {
            return Err(Refusal::BadRequest.into());
        }
        let body = self.client.request_body(self.read(kind, &slot.version, now_ms)?).await?;
        let payload: Payload<'_> =
            serde_json::from_slice(&body).map_err(|_| Error::InvalidResponse)?;
        if payload.revision != self.snapshot.revision
            || payload.bytes.len() != (slot.length as usize * 8).div_ceil(6)
        {
            return Err(Error::InvalidResponse);
        }
        let frame = transport::decode(payload.bytes).map_err(|_| Error::InvalidResponse)?;
        if digest(&frame) != slot.version {
            return Err(Error::InvalidResponse);
        }
        Ok(frame)
    }

    pub async fn release(&self, request: OperationId) -> Result<(), Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Reply {
            released: bool,
        }
        let req = command(self.snapshot.stage, "/release", request, json!({"id":self.snapshot.id}));
        let reply: Reply = self.client.request(req).await?;
        if !reply.released {
            return Err(Error::InvalidResponse);
        }
        Ok(())
    }
}
