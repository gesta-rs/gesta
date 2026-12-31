//! Protocol 2 inventory and writer leases. A client pins the first authenticated identity it
//! sees. An uninitialized endpoint permits discovery and explicit bootstrap only.

mod mutation;
pub mod operation;
pub mod pins;
mod session;
pub use session::{Preview, Session};
mod writer;

use crate::{HttpTransport, STATE_TOKEN, StateTransport, UrlStore, state::exchange};
use gesta_iac::StoreChoice;
use gesta_iac::capacity::Error as Capacity;
use gesta_iac::dispatch::Error as Dispatch;
use gesta_iac::identity::OperationId;
use gesta_iac::identity::{ProjectId, StackId, StageAddress, StageBinding, StageId, StoreId};
use gesta_iac::record::MAX_COUNTER;
use gesta_iac::registry::{Error as Refusal, Lookup, Metadata, Page};
use gesta_iac::registry::{
    Grant, Lease,
    intent::{Intent, Reply},
};
use gesta_iac::secrets::Secrets;
use gesta_state::http::{Method, PROTOCOL_HEADER, Request, Response};
use gesta_state::wire::Version;
use serde::{Deserialize, de::DeserializeOwned};
use std::{cell::Cell, fmt};

/// No endpoint, credentials, transport error strings or server text in diagnostics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    Endpoint,
    Credentials,
    Protocol,
    Unavailable,
    InvalidResponse,
    InvalidObject,
    ImmutableConflict,
    NotAdmitted,
    NotDirty,
    JournalOutcome,
    OutcomeUnknown,
    ResolutionConflict,
    WrongKind,
    NotReachable,
    PinLimit,
    NotPrepared,
    NotFound,
    Completed,
    CheckpointConflict,
    ManifestMismatch,
    MissingEvidence,
    WrongAuthority,
    StaleDecision,
    NotDecided,
    Decided,
    Aborting,
    Retired,
    AuthorityUnavailable,
    NotInstalled,
    Registry(Refusal),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Endpoint => "could not verify the registry endpoint",
            Self::Credentials => "registry credentials missing or refused",
            Self::Protocol => "state service does not support protocol 2",
            Self::Unavailable => "registry unavailable; mutation outcome unknown",
            Self::InvalidResponse => "invalid registry response",
            Self::InvalidObject => "invalid_object",
            Self::ImmutableConflict => "immutable_conflict",
            Self::NotAdmitted => "not_admitted",
            Self::NotDirty => "not_dirty",
            Self::JournalOutcome => "journal_outcome",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::ResolutionConflict => "resolution_conflict",
            Self::WrongKind => "wrong_kind",
            Self::NotReachable => "not_reachable",
            Self::PinLimit => "pin_limit",
            Self::NotPrepared => "not_prepared",
            Self::NotFound => "not_found",
            Self::Completed => "completed",
            Self::CheckpointConflict => "checkpoint_conflict",
            Self::ManifestMismatch => "manifest_mismatch",
            Self::MissingEvidence => "missing_evidence",
            Self::WrongAuthority => "wrong_authority",
            Self::StaleDecision => "stale_decision",
            Self::NotDecided => "not_decided",
            Self::Decided => "decided",
            Self::Aborting => "aborting",
            Self::Retired => "retired",
            Self::AuthorityUnavailable => "authority_unavailable",
            Self::NotInstalled => "not_installed",
            Self::Registry(error) => return error.fmt(f),
        })
    }
}

impl std::error::Error for Error {}

impl From<Refusal> for Error {
    fn from(error: Refusal) -> Self {
        Self::Registry(error)
    }
}

impl UrlStore {
    /// Select an explicit protocol 2 endpoint. Never fall back to a legacy store.
    pub async fn open_registry(
        &self,
        choice: &StoreChoice,
        secrets: &Secrets,
        expected: Option<StoreId>,
    ) -> Result<RegistryClient, Error> {
        self.open_registry_with(choice, secrets, expected, HttpTransport::new).await
    }

    /// As [`Self::open_registry`], with a transport for the selected service URL.
    pub async fn open_registry_with<T: StateTransport + 'static>(
        &self,
        choice: &StoreChoice,
        secrets: &Secrets,
        expected: Option<StoreId>,
        connect: impl FnOnce(&str) -> T,
    ) -> Result<RegistryClient, Error> {
        let StoreChoice::Url(url) = choice else { return Err(Error::Endpoint) };
        // StoreChoice::Url can also be constructed without going through the parser.
        if url.contains(['?', '#', '\\']) || StoreChoice::url(url).is_err() {
            return Err(Error::Endpoint);
        }
        let token =
            secrets.get(STATE_TOKEN).map_err(|_| Error::Credentials)?.ok_or(Error::Credentials)?;
        RegistryClient::connect(connect(url), token, expected).await
    }
}

pub struct RegistryClient {
    transport: Box<dyn StateTransport>,
    authorization: String,
    pin: Cell<Option<StoreId>>,
}

impl fmt::Debug for RegistryClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RegistryClient")
    }
}

impl RegistryClient {
    /// Probe without credentials, then authenticate even when no expected id was supplied.
    /// A pinned open of an uninitialized service fails instead of offering bootstrap.
    pub async fn connect(
        transport: impl StateTransport + 'static,
        token: impl AsRef<str>,
        expected: Option<StoreId>,
    ) -> Result<Self, Error> {
        let token = token.as_ref();
        if token.is_empty() {
            return Err(Error::Credentials);
        }
        let probe = Request::new(Method::Get, "/v2/version");
        let reply = exchange(&transport, &probe).await.map_err(|_| Error::Unavailable)?;
        if reply.status >= 500 || reply.status == 429 {
            return Err(Error::Unavailable);
        }
        if reply.status != 200
            || !matches!(serde_json::from_slice(&reply.body), Ok(Version { protocol: 2 }))
        {
            return Err(Error::Protocol);
        }
        let client = Self {
            transport: Box::new(transport),
            authorization: format!("Bearer {token}"),
            pin: Cell::new(expected),
        };
        match client.discover().await {
            Ok(_) | Err(Error::Registry(Refusal::Uninitialized)) => Ok(client),
            Err(error) => Err(error),
        }
    }

    async fn request<T: DeserializeOwned>(&self, request: Request) -> Result<T, Error> {
        let body = self.request_body(request).await?;
        serde_json::from_slice(&body).map_err(|_| Error::InvalidResponse)
    }

    async fn request_body(&self, request: Request) -> Result<Vec<u8>, Error> {
        let request = request
            .header(PROTOCOL_HEADER, "2")
            .header("authorization", self.authorization.clone());
        let reply = exchange(&*self.transport, &request).await.map_err(|_| Error::Unavailable)?;
        match reply.status {
            200 => Ok(reply.body),
            401 | 403 => Err(Error::Credentials),
            400 | 404 | 409 | 413 | 507 => Err(refusal(&reply, &request.path)),
            426 => Err(Error::Protocol),
            429 | 500.. => Err(Error::Unavailable),
            _ => Err(Error::InvalidResponse),
        }
    }

    fn check_store(&self, store: StoreId) -> Result<(), Error> {
        match self.pin.get() {
            Some(id) if id == store => Ok(()),
            Some(_) => Err(Refusal::PinMismatch.into()),
            None => Err(Refusal::Uninitialized.into()),
        }
    }

    /// Read fresh metadata, never a cached initialization receipt.
    pub async fn discover(&self) -> Result<Metadata, Error> {
        let result = self.request::<Metadata>(Request::new(Method::Get, "/v2/identity")).await;
        let metadata = match result {
            Err(Error::Registry(Refusal::Uninitialized)) if self.pin.get().is_some() => {
                return Err(Refusal::PinMismatch.into());
            }
            other => other?,
        };
        check_metadata(&metadata)?;
        if self.pin.get().is_some() {
            self.check_store(metadata.store)?;
        } else {
            self.pin.set(Some(metadata.store));
        }
        Ok(metadata)
    }

    /// Read the live parent ids and binding together, without registering a name.
    pub async fn lookup(&self, address: &StageAddress) -> Result<Lookup, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Snapshot {
            metadata: Metadata,
            #[serde(deserialize_with = "Deserialize::deserialize")]
            project: Option<ProjectId>,
            #[serde(deserialize_with = "Deserialize::deserialize")]
            stack: Option<StackId>,
            #[serde(deserialize_with = "Deserialize::deserialize")]
            binding: Option<StageBinding>,
        }
        let Snapshot { metadata, project, stack, binding } =
            self.request(Request::new(Method::Get, "/v2/lookup").query("address", address)).await?;
        self.check_store(metadata.store)?;
        check_metadata(&metadata)?;
        if (address.project() == "default") != (project == Some(metadata.default_project))
            || (stack.is_some() && project.is_none())
            || binding.as_ref().is_some_and(|b| {
                b.store() != metadata.store
                    || b.address() != address
                    || Some(b.project()) != project
                    || Some(b.stack()) != stack
                    || b.registered_at() > metadata.membership_generation
            })
        {
            return Err(Error::InvalidResponse);
        }
        Ok(Lookup { metadata, project, stack, binding })
    }

    /// Resolve a stage id independently of its historical registration receipt.
    pub async fn resolve(&self, stage: StageId) -> Result<(StageBinding, u64), Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Resolved {
            binding: StageBinding,
            membership_generation: u64,
        }
        let Resolved { binding, membership_generation } =
            self.request(Request::new(Method::Get, format!("/v2/stages/{stage}"))).await?;
        self.check_store(binding.store())?;
        if binding.stage() != stage
            || !(binding.registered_at()..=MAX_COUNTER).contains(&membership_generation)
        {
            return Err(Error::InvalidResponse);
        }
        Ok((binding, membership_generation))
    }

    /// Discard all prior pages on `Registry(Restart)`. Never resume with a different filter.
    pub async fn list(
        &self,
        project: Option<&str>,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Page, Error> {
        if !(1..=256).contains(&limit) {
            return Err(Refusal::InvalidLimit.into());
        }
        if project.is_some_and(|name| !gesta_state::valid_name(name)) {
            return Err(Refusal::InvalidName.into());
        }
        let mut request = Request::new(Method::Get, "/v2/stages");
        request = match project {
            Some(name) => request.query("filter", format_args!("project:{name}")),
            None => request.query("filter", "all"),
        }
        .query("limit", limit);
        if let Some(cursor) = cursor {
            request = request.query("cursor", cursor);
        }
        // Only an explicit null ends the inventory. A missing cursor is a broken reply.
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Listing {
            items: Vec<StageBinding>,
            #[serde(deserialize_with = "Deserialize::deserialize")]
            next: Option<String>,
        }
        let page: Listing = self.request(request).await?;
        if page.items.len() > limit
            || page.next.as_ref().is_some_and(|next| {
                page.items.len() != limit
                    || next.is_empty()
                    || next.len() > 512
                    || Some(next.as_str()) == cursor
            })
            || !page.items.is_sorted_by(|a, b| a.address() < b.address())
        {
            return Err(Error::InvalidResponse);
        }
        for binding in &page.items {
            self.check_store(binding.store())?;
            if project.is_some_and(|p| p != binding.address().project()) {
                return Err(Error::InvalidResponse);
            }
        }
        if page.items.is_empty() {
            // Empty pages carry no binding from which to verify the store.
            self.discover().await?;
        }
        Ok(Page { items: page.items, next: page.next })
    }
}

impl gesta_iac::registry::catalog::Catalog for RegistryClient {
    type Failure = Error;

    async fn discover(&self) -> Result<Metadata, Error> {
        self.discover().await
    }
    async fn lookup(&self, address: &StageAddress) -> Result<Lookup, Error> {
        self.lookup(address).await
    }
    async fn list(
        &self,
        project: Option<&str>,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Page, Error> {
        self.list(project, limit, cursor).await
    }
    async fn send(&self, intent: Intent) -> Result<Reply, Error> {
        self.send(intent).await
    }
    async fn acquire(&self, stage: StageId, lease: &Lease) -> Result<Grant, Error> {
        self.acquire(stage, lease, lease.nonce).await
    }
    async fn renew(
        &self,
        grant: &Grant,
        ttl_ms: u64,
        request: OperationId,
    ) -> Result<Grant, Error> {
        self.renew(grant, ttl_ms, request).await
    }
    async fn release(&self, grant: &Grant, request: OperationId) -> Result<u64, Error> {
        self.release(grant, request).await
    }
}

fn hash(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b,b'0'..=b'9'|b'a'..=b'f'))
}

fn check_metadata(metadata: &Metadata) -> Result<(), Error> {
    if !(1..=MAX_COUNTER).contains(&metadata.membership_generation) {
        return Err(Error::InvalidResponse);
    }
    Ok(())
}

fn refusal(reply: &Response, path: &str) -> Error {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Body<'a> {
        error: &'a str,
    }
    let Ok(Body { error }) = serde_json::from_slice(&reply.body) else {
        return Error::InvalidResponse;
    };
    Error::Registry(match (reply.status, error) {
        (400, "bad_request" | "unknown_field") => Refusal::BadRequest,
        (400, "invalid_limit") => Refusal::InvalidLimit,
        (400, "invalid_name") => Refusal::InvalidName,
        (400, "lease_mismatch") => Refusal::LeaseMismatch,
        (409, "lease_busy") => Refusal::LeaseBusy,
        (409, "lease_lost" | "lease_expired") => Refusal::LeaseLost,
        (409, "stale_writer") => Refusal::StaleWriter,
        (409, "stale_graph" | "stale_permit") => Refusal::StalePermit,
        (409, "grant_mismatch") => Refusal::GrantMismatch,
        (409, "ack_mismatch") => Refusal::AckMismatch,
        (409, "incomplete" | "renewal_incomplete") => Refusal::Incomplete,
        (409, "recovery_only") => Refusal::RecoveryOnly,
        (409, "uninitialized") => Refusal::Uninitialized,
        (409, "upgrade_required") => Refusal::UpgradeRequired,
        (409, "already_ready") => Refusal::AlreadyReady,
        (409, "store_mismatch") => Refusal::PinMismatch,
        (409, "request_conflict") => Refusal::RequestConflict,
        (409, "id_collision") => Refusal::IdCollision,
        (409, "stale_membership") => Refusal::StaleMembership,
        (409, "counter_exhausted") => Refusal::CounterExhausted,
        (409, "already_registered") => Refusal::AlreadyRegistered,
        (409, "missing_project") => Refusal::MissingProject,
        (409, "stale_parent") => Refusal::StaleParent,
        (409, "unknown_stage") => Refusal::UnknownStage,
        (409, "retired") if path.ends_with("/owners/reserve") => return Error::Retired,
        (409, "stale_binding" | "retired") => Refusal::StaleBinding,
        (409, "restart") => Refusal::Restart,
        (400, "invalid_object") => return Error::InvalidObject,
        (409, "immutable_conflict") => return Error::ImmutableConflict,
        (409, "wrong_stage") => Refusal::WrongStage,
        (409, "wrong_operation") => Refusal::WrongOperation,
        (409, "outside_scope") => Refusal::OutsideScope,
        (409, "reserved") => Refusal::Reserved,
        (409, "key_reserved") => Refusal::KeyReserved,
        (409, "invalid_parent") => Refusal::InvalidParent,
        (409, "stale_owner") => Refusal::Dispatch(Dispatch::StaleOwner),
        (409, "stale_dirty") => Refusal::Dispatch(Dispatch::StaleDirty),
        (409, "stale_journal") => Refusal::Dispatch(Dispatch::StaleJournal),
        (409, "blocked") => Refusal::Dispatch(Dispatch::Blocked),
        (409, "not_admitted") => return Error::NotAdmitted,
        (409, "not_dirty") => return Error::NotDirty,
        (409, "journal_outcome") => return Error::JournalOutcome,
        (409, "outcome_unknown") => return Error::OutcomeUnknown,
        (409, "resolution_conflict") => return Error::ResolutionConflict,
        (409, "wrong_kind") => return Error::WrongKind,
        (409, "not_reachable") => return Error::NotReachable,
        (409, "pin_limit") => return Error::PinLimit,
        (409, "not_prepared") => return Error::NotPrepared,
        (404, "not_found") => return Error::NotFound,
        (409, "completed") => return Error::Completed,
        (409, "checkpoint_conflict") => return Error::CheckpointConflict,
        (409, "manifest_mismatch") => return Error::ManifestMismatch,
        (409, "missing_evidence") => return Error::MissingEvidence,
        (409, "wrong_authority") => return Error::WrongAuthority,
        (409, "stale_decision") => return Error::StaleDecision,
        (409, "not_decided") => return Error::NotDecided,
        (409, "decided") => return Error::Decided,
        (409, "aborting") => return Error::Aborting,
        (409, "authority_unavailable") => return Error::AuthorityUnavailable,
        (409, "decision_mismatch") => Refusal::DecisionMismatch,
        (409, "not_installed") => return Error::NotInstalled,
        (409, "fenced") => Refusal::Fenced,
        (409, "stale_cursor") => Refusal::Dispatch(Dispatch::StaleCursor),
        (409, "stale_obligations") => Refusal::Dispatch(Dispatch::StaleObligations),
        (409, "inventory_mismatch") => Refusal::Dispatch(Dispatch::InventoryMismatch),
        (409, "recovery_required") => Refusal::Recovery,
        (409, "reservation_mismatch") => Refusal::ReservationMismatch,
        (409, "reservation_conflict") => Capacity::ReservationConflict.into(),
        (409, "invalid_quote") => Capacity::InvalidQuote.into(),
        (409, "underquoted") => Capacity::Underquoted.into(),
        (409, "overflow") => Capacity::Overflow.into(),
        (409, "missing_charge") => Capacity::MissingCharge.into(),
        (409, "released") => Capacity::Released.into(),
        (409, "invalid_phase") => Capacity::InvalidPhase.into(),
        (409, "missing_object") => Capacity::MissingObject.into(),
        (409, "invalid_plan") => Capacity::InvalidPlan.into(),
        (409, "stale_plan") => Capacity::StalePlan.into(),
        (409, "bounds_pending") => Capacity::BoundsPending.into(),
        (413, "object_too_large" | "too_large") => Capacity::TooLarge.into(),
        (507, "capacity") => Capacity::Capacity.into(),
        _ => return Error::InvalidResponse,
    })
}
