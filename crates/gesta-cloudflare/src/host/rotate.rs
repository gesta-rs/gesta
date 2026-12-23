//! Vault maintenance uses the model's namespace but not its domain objects. The coordinator
//! and each shard have their own SQLite storage. Probes and visits go to opaque holder ids,
//! including holders whose aggregate is no longer in the model.

use std::{collections::BTreeMap, rc::Rc};

use futures_util::{StreamExt, TryStreamExt, stream};
use gesta_core::Millis;
use gesta_host::{
    Applied, HostError, Object,
    rotation::{self, Registration, Status, Step},
    vault::Unlocked,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use worker::{Method, ObjectNamespace, Request, Response, Stub};

use super::{DRAIN_RETRY_MS, DrainLease, Failure, Host, body, now, ok};
use crate::{
    protocol::{self, Bootstrap, VaultAdmin, call, coordinator},
    sql::DoSql,
    tx::transaction,
};

/// The coordinator acknowledges at most this many steps per alarm, even with empty shards.
const STEPS_PER_ALARM: usize = 16;
/// Bound outstanding subrequests independently of the number of shards and of page size.
const FAN_OUT: usize = 6;

#[derive(Serialize, Deserialize)]
enum Rpc {
    Origin,
    Register { id: String, root: String },
    Import { origin: String, id: String, epoch: u64 },
    Step(Step),
    Probe,
    Visit { epoch: u64, target: String },
}

#[derive(Serialize)]
struct Report<'a> {
    #[serde(flatten)]
    status: Status,
    active: &'a str,
    roots: BTreeMap<&'a str, &'a str>,
}

fn unavailable(reason: &'static str) -> Failure {
    HostError::VaultUnavailable(reason.into()).into()
}

fn shard_name(model: &str, shard: u8) -> String {
    format!("{model}.vault:holders/{shard}")
}

fn named(namespace: &ObjectNamespace, name: &str) -> Result<Stub, Failure> {
    namespace.get_by_name(name).map_err(|_| unavailable("cannot reach the holder index"))
}

fn holder(namespace: &ObjectNamespace, id: &str) -> Result<Stub, Failure> {
    namespace
        .id_from_string(id)
        .and_then(|id| id.get_stub())
        .map_err(|_| Failure::BadRequest("invalid vault holder id".into()))
}

fn check_bootstrap(page: &Bootstrap, model: &str, namespace: &str) -> Result<(), Failure> {
    if page.model != model || page.namespace != namespace {
        return Err(Failure::BadRequest("wrong vault model or namespace".into()));
    }
    if page.verify {
        if !page.ids.is_empty() || page.authoritative {
            return Err(Failure::BadRequest("attest inventory separately from import".into()));
        }
    } else if page.ids.is_empty() || page.ids.len() > protocol::MAX_TOUCH_IDS {
        return Err(Failure::BadRequest("a vault page needs 1 to 100 ids".into()));
    }
    Ok(())
}

impl Host {
    /// Only the insert boundary asks for a registration. Roll back *all* work first and run it
    /// again on current state, including receipt, key and tombstone checks. An old permission
    /// can lose a race to a visit: obtain a new one, never reuse the permission or the wrap.
    pub(super) async fn key_tx<T: 'static>(
        &self,
        may_create: bool,
        work: impl Fn(&DoSql, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, Failure> {
        if !may_create || !matches!(self.vault.get(), Some(Some(_))) {
            return self.tx(work);
        }
        let work = Rc::new(work);
        let first = work.clone();
        let mut result = self.tx(move |db, object| first(db, object));
        // A second registration covers a fence that overtook the first. If another rotation
        // races that one too, let the caller retry rather than holding the request open.
        for _ in 0..2 {
            if !matches!(result, Err(Failure::Host(HostError::RegistrationRequired))) {
                return result;
            }
            let id = self.state.id().to_string();
            let root = self.object()?.active_root()?.to_owned();
            let namespace = self.namespace()?;
            let model = self.model()?;
            let shard = named(&namespace, &shard_name(model.name(), rotation::shard(&id)))?;
            let register = Rpc::Register { id: id.clone(), root };
            let permission: Registration = self.rpc(&shard, &register).await?;
            let retry = work.clone();
            result = self.tx(move |db, object| {
                object.with_registration(&id, permission, || retry(db, object))
            });
        }
        match result {
            Err(Failure::Host(HostError::RegistrationRequired)) => {
                Err(unavailable("the vault moved past the registration"))
            }
            other => other,
        }
    }

    /// Unlike a normal transaction, this neither resolves an object against the current model
    /// nor creates a domain schema. A rewrap does not change any watch's point or outbox.
    fn maintenance<T: 'static>(
        &self,
        work: impl FnOnce(&DoSql) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, Failure> {
        let db = self.sql();
        let (value, alarm) =
            transaction(&self.raw_storage()?, self.raw_storage()?, None, move || work(&db))?;
        if alarm.is_some() {
            self.rows.add_alarm();
        }
        Ok(value)
    }

    fn loaded(&self) -> Result<Rc<Unlocked>, Failure> {
        self.vault
            .get()
            .cloned()
            .flatten()
            .ok_or_else(|| unavailable("the vault's roots are not loaded"))
    }

    fn addressed_as(&self, name: &str) -> Result<bool, Failure> {
        let id = self.state.id();
        if let Some(actual) = id.name() {
            return Ok(actual == name);
        }
        let namespace = self.namespace()?;
        let expected = namespace
            .id_from_name(name)
            .map_err(|_| unavailable("cannot identify the vault object"))?;
        Ok(expected.to_string() == id.to_string())
    }

    pub(super) fn is_coordinator(&self) -> Result<bool, Failure> {
        // An alarm can wake a cold instance without its original name.
        if self.object.borrow().is_some()
            || self.state.id().name().is_some_and(|name| !name.ends_with(".vault:rotation"))
        {
            return Ok(false);
        }
        self.addressed_as(&coordinator(self.model()?.name()))
    }

    fn require_shard(&self, shard: u8) -> Result<(), Failure> {
        if shard < rotation::SHARDS
            && self.addressed_as(&shard_name(self.model()?.name(), shard))?
        {
            Ok(())
        } else {
            Err(Failure::BadRequest("misdirected vault shard request".into()))
        }
    }

    /// A missing coordinator is not proof of a fresh deployment. Only provisioning can set
    /// that flag, bound to a namespace generation. An unmanaged namespace starts unverified.
    fn origin(&self) -> Result<String, Failure> {
        if !self.is_coordinator()? {
            return Err(Failure::BadRequest("not the vault coordinator".into()));
        }
        let model = self.model()?;
        let vault = self.loaded()?;
        let namespace = self
            .env
            .var("GESTA_VAULT_NAMESPACE")
            .ok()
            .map(|value| value.to_string())
            .filter(|name| !name.is_empty());
        let fresh = namespace.is_some()
            && self.env.var("GESTA_VAULT_FRESH").is_ok_and(|flag| flag.to_string() == "1");
        let namespace = namespace.unwrap_or_else(|| self.state.id().to_string());
        self.maintenance(move |db| {
            rotation::init(db, model.name(), &namespace, vault.roots().active_id(), fresh)
                .map(Applied::new)
        })
    }

    /// Ask the coordinator once per shard isolate, not once per holder. Only this immutable
    /// id is cached. Each permission still checks the shard's current root and epoch in SQL.
    async fn shard_origin(&self) -> Result<Rc<str>, Failure> {
        if let Some(origin) = self.origin.get() {
            return Ok(origin.clone());
        }
        let stub = named(&self.namespace()?, &coordinator(self.model()?.name()))?;
        let origin: Rc<str> = self.rpc::<String>(&stub, &Rpc::Origin).await?.into();
        Ok(self.origin.get_or_init(|| origin).clone())
    }

    async fn rpc<T: DeserializeOwned>(&self, stub: &Stub, request: &Rpc) -> Result<T, Failure> {
        call(stub, Method::Post, protocol::VAULT_RPC, Some(request), self.config.call_timeout)
            .await
            .map_err(|_| unavailable("vault maintenance call failed"))
    }

    pub(super) async fn vault_rpc(&self, req: &mut Request) -> Result<Response, Failure> {
        match body::<Rpc>(req).await? {
            Rpc::Origin => ok(&self.origin()?),
            Rpc::Register { id, root } => {
                self.require_shard(rotation::shard(&id))?;
                let origin = self.shard_origin().await?;
                ok(&self.maintenance(move |db| {
                    rotation::register(db, &origin, &id, &root).map(Applied::new)
                })?)
            }
            Rpc::Import { origin, id, epoch } => {
                self.require_shard(rotation::shard(&id))?;
                self.maintenance(move |db| {
                    rotation::import_id(db, &origin, &id, epoch).map(Applied::new)
                })?;
                ok(&())
            }
            Rpc::Step(step) => {
                let (Step::Advance { shard, .. } | Step::Page { shard, .. }) = &step;
                self.require_shard(*shard)?;
                ok(&self.maintenance(move |db| match step {
                    Step::Advance { .. } => {
                        rotation::advance(db, &step)?;
                        Ok(Applied::new(Vec::new()))
                    }
                    Step::Page { .. } => rotation::page(db, &step).map(Applied::new),
                })?)
            }
            Rpc::Probe => {
                let model = self.model()?;
                ok(&self
                    .maintenance(move |db| rotation::probe(db, model.name()).map(Applied::new))?)
            }
            Rpc::Visit { epoch, target } => {
                let model = self.model()?;
                let vault = self.loaded()?;
                self.maintenance(move |db| {
                    rotation::visit(db, model.name(), &vault, epoch, &target).map(Applied::new)
                })?;
                ok(&())
            }
        }
    }

    pub(super) async fn vault_admin(&self, request: VaultAdmin) -> Result<Response, Failure> {
        let origin = self.origin()?;
        let status = match request {
            VaultAdmin::Bootstrap(page) => return self.bootstrap(page, origin).await,
            VaultAdmin::Status => self.maintenance(|db| rotation::status(db).map(Applied::new))?,
            VaultAdmin::Start(start) => {
                let vault = self.loaded()?;
                self.maintenance(move |db| {
                    let value = rotation::start(db, &start, vault.roots())?;
                    let alarm = (!value.complete).then(now);
                    Ok(Applied { value, alarm })
                })?
            }
        };
        let model = self.model()?;
        let bindings = model.vault().ok_or(HostError::NoVault)?;
        let vault = self.loaded()?;
        let active = vault.roots().active_id();
        let mut roots = BTreeMap::from([(bindings.root_binding(), active)]);
        for (name, root) in bindings.older_bindings().iter().zip(vault.roots().older()) {
            roots.insert(*name, root.id());
        }
        ok(&Report { status, active, roots })
    }

    async fn bootstrap(&self, page: Bootstrap, origin: String) -> Result<Response, Failure> {
        let status = self.maintenance(|db| rotation::status(db).map(Applied::new))?;
        check_bootstrap(&page, &status.model, &status.namespace)?;
        if page.verify {
            self.maintenance(|db| rotation::verify_inventory(db).map(Applied::new))?;
            return ok(&serde_json::json!({"registered": 0}));
        }
        // Do not allow another page to finish our import while a probe is in flight. The
        // persistent invalidation survives a crash; resending the page repeats only safe calls.
        if self.draining.replace(true) {
            return Err(unavailable("the coordinator is busy"));
        }
        let _lease = DrainLease(&self.draining);
        let epoch = self.maintenance(|db| rotation::invalidate_inventory(db).map(Applied::new))?;
        let namespace = &self.namespace()?;
        let own = &self.state.id().to_string();
        let model = &page.model;
        let origin = &origin;
        let import = |id: String| async move {
            let found = if &id == own {
                false
            } else {
                self.rpc::<bool>(&holder(namespace, &id)?, &Rpc::Probe).await?
            };
            if !found {
                if page.authoritative {
                    return Err(Failure::BadRequest("a known vault holder is missing".into()));
                }
                return Ok(0_u64);
            }
            let shard = named(namespace, &shard_name(model, rotation::shard(&id)))?;
            self.rpc::<()>(&shard, &Rpc::Import { origin: origin.clone(), id, epoch }).await?;
            Ok(1)
        };
        let registered = stream::iter(page.ids)
            .map(import)
            .buffer_unordered(FAN_OUT)
            .try_fold(0, |count, found| async move { Ok(count + found) })
            .await?;
        self.maintenance(|db| rotation::finish_inventory(db).map(Applied::new))?;
        ok(&serde_json::json!({"registered": registered}))
    }

    /// Advance one shard or visit one page. Do not acknowledge a prefix of a page. A lost
    /// response repeats the same transition or visits, including any successful rewraps.
    async fn drive_step(&self, step: &Step) -> Result<Vec<String>, Failure> {
        let (Step::Advance { shard, target, .. } | Step::Page { shard, target, .. }) = step;
        if self.loaded()?.roots().active_id() != target {
            return Err(unavailable("rotation target is not active"));
        }
        let namespace = self.namespace()?;
        let shard = named(&namespace, &shard_name(self.model()?.name(), *shard))?;
        let ids: Vec<String> = self.rpc(&shard, &Rpc::Step(step.clone())).await?;
        if let Step::Page { epoch, .. } = step {
            let visit = &Rpc::Visit { epoch: *epoch, target: target.clone() };
            let namespace = &namespace;
            stream::iter(&ids)
                .map(|id| async move { self.rpc::<()>(&holder(namespace, id)?, visit).await })
                .buffer_unordered(FAN_OUT)
                .try_collect::<()>()
                .await?;
        }
        Ok(ids)
    }

    pub(super) async fn rotation_alarm(&self, started: Millis) -> Result<(), Failure> {
        let budget = u64::try_from(self.config.drain_budget.as_millis()).unwrap_or(u64::MAX);
        for index in 1..=STEPS_PER_ALARM {
            let next = self.maintenance(|db| rotation::next(db).map(Applied::new))?;
            let Some(step) = next else { return Ok(()) };
            // A deployment may have replaced the bound namespace since the alarm was set.
            let result = if index == 1
                && let Err(error) = self.origin()
            {
                Err(error)
            } else {
                self.drive_step(&step).await
            };
            let ids = match result {
                Ok(ids) => ids,
                Err(_) => {
                    return self.maintenance(move |db| {
                        rotation::fail(db, &step)?;
                        Ok(Applied { value: (), alarm: Some(now() + DRAIN_RETRY_MS) })
                    });
                }
            };
            let handoff = index == STEPS_PER_ALARM || now().saturating_sub(started) >= budget;
            let complete = self.maintenance(move |db| {
                let complete = rotation::ack(db, &step, &ids)?.complete;
                // Keep a wake-up even if the isolate dies between this commit and the next call.
                let alarm =
                    (!complete).then(|| if handoff { now() } else { now() + DRAIN_RETRY_MS });
                Ok(Applied { value: complete, alarm })
            })?;
            if complete || handoff {
                break;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
