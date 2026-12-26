//! Memory has an authoritative namespace: even a removed type's database remains in `orphans`.
//! As on Cloudflare, only an opaque id crosses into the holder index. The scheduler resolves it
//! without constructing a domain object or consulting the current manifest.

use std::{
    collections::{BTreeMap, btree_map::Entry},
    rc::Rc,
    sync::Arc,
};

use gesta_core::Model;
use gesta_host::{
    Applied, HostError, Limits, Object, SqlConn,
    archive::sha256_hex,
    driver::vault::{self, Pass, Rotation, Sealing},
    rotation::{self, Registration, Start, Status},
    vault::{KEY_CACHE_CAPACITY, KeyCache, Unlocked},
};

use super::{Inner, Memory, Slot, host, memory_vault, transaction};
use crate::SqliteConn;

#[derive(Default)]
pub(super) struct Index {
    // Capture the first root at deployment, not on demand: the first use may follow an upgrade.
    origin: Option<(String, String)>,
    coordinator: Option<SqliteConn>,
    shards: BTreeMap<u8, SqliteConn>,
    // The scheduler's reverse lookup, not a table in the vault index.
    names: BTreeMap<String, String>,
}

impl Index {
    pub(super) fn new(model: &Model, vault: Option<&Unlocked>) -> Self {
        let origin = vault.map(|v| (model.name().to_owned(), v.roots().active_id().to_owned()));
        Self { origin, ..Self::default() }
    }

    fn shard_tx<T>(
        &mut self,
        part: u8,
        call: impl FnOnce(&dyn SqlConn, &str) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        let (_, origin) = self.origin.as_ref().ok_or(HostError::NoVault)?;
        let db = match self.shards.entry(part) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(SqliteConn::open_in_memory()?),
        };
        transaction(db, |db| call(db, origin))
    }

    fn remember(&mut self, name: &str) -> String {
        let id = sha256_hex(name.as_bytes());
        self.names.entry(id.clone()).or_insert_with(|| name.to_owned());
        id
    }
}

fn lost_answer() -> HostError {
    HostError::VaultUnavailable("a vault transaction did not answer".into())
}

impl Slot {
    /// Restarting an old writer during a rollout must not give it the new build's root.
    pub(super) fn rebuild(
        &mut self,
        latest: &Arc<Model>,
        limits: Limits,
        vault: &Option<Rc<Unlocked>>,
    ) -> Result<(), HostError> {
        let old;
        let loaded = if Arc::ptr_eq(latest, &self.model) {
            vault
        } else {
            old = memory_vault(&self.model);
            &old
        };
        self.object = host(self.model.clone(), self.object.name(), limits, loaded)?;
        self.following = super::follow::Following::default();
        Ok(())
    }
}

impl Inner {
    pub(super) fn reload_vault(&mut self, model: &Model) {
        self.vault = memory_vault(model);
        self.key_cache = KeyCache::new(self.limits.key_cache, KEY_CACHE_CAPACITY);
        if self.rotation.origin.is_none() {
            self.rotation = Index::new(model, self.vault.as_deref());
        }
    }

    fn vault_step<T>(
        &mut self,
        call: impl FnOnce(&mut Self) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        self.try_step(call)?.ok_or_else(lost_answer)
    }

    /// A new Memory always provisions empty storage. Delaying the SQLite open keeps creation
    /// infallible and avoids paying for the coordinator in schedules that never make a key.
    fn provision(&mut self) -> Result<(), HostError> {
        if self.vault.is_none() {
            return Err(HostError::NoVault);
        }
        let (model, _) = self.rotation.origin.as_ref().ok_or(HostError::NoVault)?;
        if model != self.model.name() {
            return Err(HostError::RotationConflict);
        }
        if self.rotation.coordinator.is_none() {
            self.vault_step(|inner| {
                let (_, origin) = inner.rotation.origin.as_ref().ok_or(HostError::NoVault)?;
                let db = SqliteConn::open_in_memory()?;
                transaction(&db, |db| {
                    rotation::init(db, inner.model.name(), "memory", origin, true)
                })?;
                inner.rotation.coordinator = Some(db);
                Ok(())
            })?;
        }
        Ok(())
    }

    fn control<T>(
        &mut self,
        call: impl FnOnce(&dyn SqlConn) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        self.provision()?;
        self.vault_step(|inner| {
            let db = inner.rotation.coordinator.as_ref().ok_or(HostError::NoVault)?;
            transaction(db, |db| call(db))
        })
    }

    fn register(&mut self, name: &str) -> Result<(String, Registration), HostError> {
        self.provision()?;
        let id = self.rotation.remember(name);
        let permission = self.vault_step(|inner| {
            let slot = inner.objects.get(name).ok_or(HostError::RotationConflict)?;
            let root = slot.object.active_root()?;
            inner.rotation.shard_tx(rotation::shard(&id), |db, origin| {
                rotation::register(db, origin, &id, root)
            })
        })?;
        Ok((id, permission))
    }

    /// Only a first insert asks for a registration. Its failed transaction has rolled back
    /// before we contact the shard. The retry rereads the key, tombstone and floor together.
    pub(super) fn sealing_tx<T>(
        &mut self,
        name: &str,
        call: impl Fn(&SqliteConn, &Object) -> Result<Applied<T>, HostError>,
    ) -> Result<T, HostError> {
        let mut sealing = Sealing::default();
        let mut result = self.slot(name)?.tx(&call);
        while let Err(error) = result {
            sealing.retry(error)?;
            let (id, permission) = self.register(name)?;
            result = self
                .step(name, |inner| {
                    inner.slot(name)?.tx(|db, object| {
                        object.with_registration(&id, permission, || call(db, object))
                    })
                })
                .and_then(|answer| answer.ok_or_else(lost_answer));
        }
        result
    }

    fn visit(&mut self, id: &str, epoch: u64, target: &str) -> Result<(), HostError> {
        self.vault_step(|inner| {
            let name = inner.rotation.names.get(id).ok_or(HostError::RotationConflict)?;
            let slot = inner.objects.get(name).or_else(|| inner.orphans.get(name));
            let slot = slot.ok_or(HostError::RotationConflict)?;
            let vault = inner.vault.as_deref().ok_or(HostError::NoVault)?;
            transaction(&slot.db, |db| {
                rotation::visit(db, inner.model.name(), vault, epoch, target)
            })
        })
    }

    fn apply_rotation(&mut self, rotation: &Rotation) -> Result<Vec<String>, HostError> {
        let step = rotation.request(self.vault.as_deref().ok_or(HostError::NoVault)?)?;
        let ids = self.vault_step(|inner| {
            inner.rotation.shard_tx(vault::shard(step), |db, _| vault::apply_shard(db, step))
        })?;
        if let Some((epoch, target)) = rotation.visits() {
            for id in &ids {
                self.visit(id, epoch, target)?;
            }
        }
        Ok(ids)
    }
}

impl Memory {
    /// Start or resume a pass to the loaded active root. `epoch` is the last completed epoch,
    /// initially zero. A run id is bound to both that epoch and the target root.
    pub fn rotate_start(&self, run: &str, epoch: u64) -> Result<Status, HostError> {
        let mut inner = self.inner.borrow_mut();
        let vault = inner.vault.clone().ok_or(HostError::NoVault)?;
        let target = vault.roots().active_id().to_owned();
        let start = Start { run: run.into(), epoch, target };
        let now = inner.now;
        Ok(inner.control(|db| vault::start(db, &start, &vault, now))?.value)
    }

    /// The durable rotation cursor, last failure and inventory coverage. Does not drive the pass.
    pub fn rotate_status(&self) -> Result<Status, HostError> {
        self.inner.borrow_mut().control(rotation::status)
    }

    /// Advance one shard or visit one bounded page of holders. The cursor moves only after the
    /// entire page has answered. A lost answer leaves that step safe to repeat.
    pub fn rotate_step(&self) -> Result<Status, HostError> {
        let mut inner = self.inner.borrow_mut();
        let pass = Pass::new(inner.now, 0);
        let Some(rotation) = inner.control(|db| pass.next(db))? else {
            return inner.control(rotation::status);
        };
        let visits = inner.apply_rotation(&rotation);
        let now = inner.now;
        inner.control(|db| rotation.finish(db, visits, now))?.value.result
    }

    /// Run [`Memory::rotate_start`] and [`Memory::rotate_step`] to completion. After an error,
    /// retry with the same `run` and original `epoch` to resume from the durable cursor.
    pub fn rotate(&self, run: &str, epoch: u64) -> Result<Status, HostError> {
        let mut status = self.rotate_start(run, epoch)?;
        while !status.complete {
            status = self.rotate_step()?;
        }
        Ok(status)
    }

    /// Import a pre-index vault. Memory can enumerate its complete namespace, including orphans.
    /// An interrupted import must be repeated. Retirement needs a new pass after the import.
    pub fn vault_inventory(&self) -> Result<(), HostError> {
        let mut inner = self.inner.borrow_mut();
        let epoch = inner.control(rotation::invalidate_inventory)?;
        let holders = inner.vault_step(|inner| {
            let mut holders = Vec::new();
            for (name, slot) in inner.objects.iter().chain(&inner.orphans) {
                if transaction(&slot.db, |db| rotation::probe(db, inner.model.name()))? {
                    holders.push(inner.rotation.remember(name));
                }
            }
            Ok(holders)
        })?;
        for id in holders {
            inner.vault_step(|inner| {
                inner.rotation.shard_tx(rotation::shard(&id), |db, origin| {
                    rotation::import_id(db, origin, &id, epoch)
                })
            })?;
        }
        inner.control(rotation::finish_inventory)?;
        inner.control(rotation::verify_inventory)
    }
}

#[cfg(test)]
mod tests {
    use gesta_core::{Address, Binding, Vault, bindings::Secret};
    use gesta_host::{KeyAnswer, SqlValue, rotation::Step};

    use super::*;
    use crate::Crash;

    const A: Binding<Secret> = Binding::new("ROOT_A");
    const B: Binding<Secret> = Binding::new("ROOT_B");

    fn model(root: Binding<Secret>, older: &[Binding<Secret>]) -> Model {
        let vault = Vault::root(root).older(older.iter().copied());
        Model::builder("Test").vault(vault).build().unwrap()
    }

    fn make_key(memory: &Memory, name: &str) -> KeyAnswer {
        memory.inner.borrow_mut().key_call(name, |db, object| object.key_get(db, 1)).unwrap()
    }

    #[test]
    fn a_namespace_transfer_cannot_reuse_the_previous_namespaces_coverage() {
        use gesta_host::vault::{RootKey, Roots};

        let db = SqliteConn::open_in_memory().unwrap();
        let active = RootKey::from_bytes([1; 32]);
        let origin = active.id().to_owned();
        transaction(&db, |db| rotation::init(db, "Bank", "n1", &origin, true)).unwrap();
        let roots = Roots::new(RootKey::from_bytes([2; 32]), vec![active]);
        let target = roots.active_id();
        let start = Start { run: "first".into(), epoch: 0, target: target.into() };
        transaction(&db, |db| rotation::start(db, &start, &roots)).unwrap();
        let shards: Vec<_> =
            (0..rotation::SHARDS).map(|_| SqliteConn::open_in_memory().unwrap()).collect();
        while let Some(step) = transaction(&db, |db| rotation::next(db)).unwrap() {
            let ids = match &step {
                Step::Advance { shard, .. } => {
                    transaction(&shards[usize::from(*shard)], |db| rotation::advance(db, &step))
                        .unwrap();
                    Vec::new()
                }
                Step::Page { shard, .. } => {
                    transaction(&shards[usize::from(*shard)], |db| rotation::page(db, &step))
                        .unwrap()
                }
            };
            transaction(&db, |db| rotation::ack(db, &step, &ids)).unwrap();
        }
        let before = transaction(&db, |db| rotation::status(db)).unwrap();
        assert!(before.complete && !before.inventory_unverified);

        let transfer =
            |namespace| transaction(&db, |db| rotation::init(db, "Bank", namespace, target, false));
        assert_eq!(transfer("n2").unwrap(), origin);
        let moved = transaction(&db, |db| rotation::status(db)).unwrap();
        assert_eq!(moved.namespace, "n2");
        assert!(moved.inventory_unverified);
        assert_eq!(transfer("n1"), Err(HostError::RotationConflict));
        transaction(&db, |db| rotation::verify_inventory(db)).unwrap();
        let verified = transaction(&db, |db| rotation::status(db)).unwrap();
        assert!(verified.inventory_unverified, "the new namespace still needs its own pass");
    }

    #[test]
    fn a_frozen_coordinator_hands_off_and_a_failed_step_keeps_its_cursor() {
        let memory = Memory::new(model(A, &[]));
        memory.upgrade(model(B, &[A]));
        memory.rotate_start("to-b", 0).unwrap();
        let mut inner = memory.inner.borrow_mut();
        let now = inner.now;
        let mut pass = Pass::new(now, 60_000);
        let advanced = loop {
            let step = inner.control(|db| pass.next(db)).unwrap().unwrap();
            let visits = inner.apply_rotation(&step);
            let commit = inner.control(|db| step.finish(db, visits, now)).unwrap();
            let status = commit.value.result.unwrap();
            let Some(more) = commit.value.more else {
                assert_eq!(commit.alarm, Some(now));
                break status.advanced;
            };
            assert!(commit.alarm.is_some_and(|at| at > now));
            pass = more;
        };
        assert!(advanced > 0 && advanced < rotation::SHARDS);

        let step = inner.control(|db| Pass::new(now, 60_000).next(db)).unwrap().unwrap();
        // The shard advanced, but its response was lost before the coordinator could commit.
        inner.apply_rotation(&step).unwrap();
        let commit = inner.control(|db| step.finish(db, Err(lost_answer()), now)).unwrap();
        assert!(commit.value.result.is_err() && commit.value.more.is_none());
        assert!(commit.alarm.is_some_and(|at| at > now));
        drop(inner);
        assert_eq!(memory.rotate_status().unwrap().advanced, advanced);
        assert_eq!(memory.rotate_step().unwrap().advanced, advanced + 1);
    }

    #[test]
    fn a_delayed_registration_cannot_insert_after_a_visit_even_when_the_root_returns() {
        let memory = Memory::new(model(A, &[]));
        let name = "Test.key:s/late";
        let (id, permission) = {
            let mut inner = memory.inner.borrow_mut();
            inner.slot(name).unwrap();
            inner.register(name).unwrap()
        };
        memory.upgrade(model(B, &[A]));
        memory.rotate("to-b", 0).unwrap();
        memory.upgrade(model(A, &[B]));
        memory.rotate("back", 1).unwrap();

        let stale =
            memory.inner.borrow_mut().slot(name).unwrap().tx(|db, object| {
                object.with_registration(&id, permission, || object.key_get(db, 1))
            });
        assert_eq!(stale, Err(HostError::RegistrationRequired));
        let tables = "SELECT 1 FROM sqlite_master WHERE name = 'gesta_meta'";
        assert!(memory.object_query(&Address::key("late"), tables).unwrap().is_empty());
        assert!(matches!(make_key(&memory, name), KeyAnswer::Key(_)));
    }

    #[test]
    fn a_fenced_insert_gets_one_fresh_permission_before_returning_unavailable() {
        let memory = Memory::new(model(A, &[]));
        let mut inner = memory.inner.borrow_mut();
        let vault = inner.vault.clone().unwrap();
        for fences in [1, 2] {
            let name = format!("Test.key:s/race{fences}");
            let attempts = std::cell::Cell::new(0);
            let result = inner.sealing_tx(&name, |db, object| {
                let attempt = attempts.get();
                attempts.set(attempt + 1);
                // Present a later floor to the insert. The failed transaction rolls it back
                // so the next attempt can see either the same race or a usable permission.
                if (1..=fences).contains(&attempt) {
                    rotation::visit(db, "Test", &vault, 1, vault.roots().active_id())?;
                }
                object.key_get(db, 1)
            });
            assert_eq!(attempts.get(), 3);
            if fences == 1 {
                assert!(matches!(result, Ok(KeyAnswer::Key(_))));
            } else {
                assert!(matches!(result, Err(HostError::VaultUnavailable(_))));
            }
        }
    }

    #[test]
    fn a_stale_writer_cannot_register_even_after_restarting_its_isolate() {
        let memory = Memory::new(model(A, &[]));
        let name = "Test.key:s/old";
        memory.inner.borrow_mut().slot(name).unwrap();
        memory.begin_rollout(Arc::new(model(B, &[A])));
        memory.rotate("to-b", 0).unwrap();
        memory.inner.borrow_mut().restart(name).unwrap();
        let result = memory.inner.borrow_mut().key_call(name, |db, o| o.key_get(db, 1));
        assert!(matches!(result, Err(HostError::VaultUnavailable(_))));
        memory.upgrade(model(B, &[]));
        assert!(matches!(make_key(&memory, name), KeyAnswer::Key(_)));
    }

    #[test]
    fn incomplete_inventory_blocks_rotation_and_import_requires_fresh_coverage() {
        let memory = Memory::new(model(A, &[]));
        let name = "Test.key:s/legacy";
        make_key(&memory, name);
        // A legacy holder has a live wrap but no registration or scheduler lookup.
        {
            let mut inner = memory.inner.borrow_mut();
            inner.rotation.shards.clear();
            inner.rotation.names.clear();
        }
        memory.upgrade(model(B, &[A]));
        memory.rotate("missed", 0).unwrap();
        memory.crash_at(memory.steps() + 1, Crash::After);
        assert!(matches!(memory.vault_inventory(), Err(HostError::VaultUnavailable(_))));
        assert!(memory.rotate_status().unwrap().inventory_unverified);
        assert_eq!(memory.rotate_start("blocked", 1).unwrap_err(), HostError::RotationConflict);
        memory.vault_inventory().unwrap();
        assert!(memory.rotate_status().unwrap().inventory_unverified);
        let pass = memory.rotate("covered", 1).unwrap();
        assert!(!pass.inventory_unverified);
        memory.upgrade(model(B, &[]));
        let root = memory.object_query(&Address::key("legacy"), "SELECT root FROM gesta_keys");
        assert_eq!(root.unwrap(), [[SqlValue::Text(pass.target)]]);
    }
}
