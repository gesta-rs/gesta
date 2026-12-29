//! The coordinator, index shards and holders commit independently. The coordinator cursor
//! is also the durable wake: only a fully acknowledged page may advance it.

use std::cell::{Cell, RefCell};

use gesta_core::Model;
use gesta_host::{
    Applied, HostError, Object, SqlConn,
    driver::vault::{self, Pass, Sealing},
    rotation::{self, Start, Status},
    vault::{KeyCache, Unlocked},
};
use gesta_sqlite::SqliteConn;

use crate::{Native, Stage, barrier, now};

mod admin;
mod keys;
#[cfg(test)]
mod tests;

const COORDINATOR: &str = "vault-rotation";

fn shard_name(part: u8) -> String {
    format!("vault-holders-{part}")
}

struct Index {
    coordinator: SqliteConn,
    origin: String,
    running: Cell<bool>,
    importing: tokio::sync::Mutex<()>,
    cache: RefCell<Option<KeyCache>>,
}

pub(crate) struct Rotation(Option<Index>);

impl Stage {
    /// Deployment evidence read under the stage lock. Never provision on this path.
    pub fn rotation_status(&self) -> Result<Status, HostError> {
        let db = SqliteConn::from(self.existing_store(COORDINATOR)?);
        let status = rotation::status(&db)?;
        if status.namespace != self.namespace() {
            return Err(HostError::RotationConflict);
        }
        Ok(status)
    }
}

fn running(status: &Status) -> bool {
    !status.complete && !status.run.is_empty()
}

fn check_roots(status: &Status, vault: &Unlocked) -> Result<(), HostError> {
    let roots = vault.roots();
    let loaded =
        |id: &str| roots.active_id() == id || roots.older().iter().any(|root| root.id() == id);
    if !loaded(&status.target)
        || (running(status) && (status.target != roots.active_id() || !loaded(&status.source)))
    {
        return Err(HostError::RotationConflict);
    }
    Ok(())
}

impl Rotation {
    pub(crate) fn open(
        stage: &Stage,
        model: &Model,
        vault: Option<&Unlocked>,
    ) -> Result<Self, HostError> {
        if model.vault().is_some() != vault.is_some() {
            return Err(HostError::NoVault);
        }
        let Some(vault) = vault else { return Ok(Self(None)) };
        let fresh = stage.fresh();
        let open = |name: &str| {
            if fresh { stage.store(name, "") } else { stage.existing_store(name) }
        };
        let coordinator = SqliteConn::from(open(COORDINATOR)?);
        coordinator.begin()?;
        // Do not let init transfer a namespace or reconstruct a lost coordinator on reopen.
        if !fresh {
            let status = rotation::status(&coordinator)?;
            if status.model != model.name() || status.namespace != stage.namespace() {
                return Err(HostError::RotationConflict);
            }
        }
        let origin = rotation::init(
            &coordinator,
            model.name(),
            stage.namespace(),
            vault.roots().active_id(),
            fresh,
        )?;
        let status = rotation::status(&coordinator)?;
        check_roots(&status, vault)?;
        coordinator.commit()?;
        // Reserve every shard before serving, including those with no holders. At runtime
        // open only the addressed shard and never create a missing database.
        for part in 0..rotation::SHARDS {
            open(&shard_name(part))?;
        }
        Ok(Self(Some(Index {
            coordinator,
            origin,
            running: Cell::new(running(&status)),
            importing: Default::default(),
            cache: RefCell::default(),
        })))
    }

    fn index(&self) -> Result<&Index, HostError> {
        self.0.as_ref().ok_or(HostError::NoVault)
    }
}

impl Native {
    fn unlocked(&self) -> Result<&Unlocked, HostError> {
        self.vault.as_deref().ok_or(HostError::NoVault)
    }

    fn control<T>(
        &self,
        work: impl FnOnce(&dyn SqlConn) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        self.transaction(&self.rotation.index()?.coordinator, |db| work(db))
    }

    fn shard_tx<T>(
        &self,
        part: u8,
        work: impl FnOnce(&dyn SqlConn, &str) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        let index = self.rotation.index()?;
        let shard = SqliteConn::from(self.stage.existing_store(&shard_name(part))?);
        self.transaction(&shard, |db| work(db, &index.origin))
    }

    pub(crate) fn registered<T>(
        &self,
        name: &str,
        work: impl Fn(&dyn SqlConn, &Object) -> Result<Applied<T>, HostError>,
    ) -> Result<T, HostError> {
        let mut sealing = Sealing::default();
        let mut result = self.tx(name, &work);
        while let Err(error) = result {
            // Only a rolled-back first insertion can request another permission.
            sealing.retry(error)?;
            let id = self.object_id(name);
            let root = self.unlocked()?.roots().active_id();
            let permission = self.shard_tx(rotation::shard(&id), |db, origin| {
                rotation::register(db, origin, &id, root)
            })?;
            barrier("registration");
            result = self.tx(name, |db, object| {
                object.with_registration(&id, permission, || work(db, object))
            });
        }
        result
    }

    fn rotate_start(&self, start: &Start) -> Result<Status, HostError> {
        let index = self.rotation.index()?;
        let vault = self.unlocked()?;
        let applied = self.control(|db| vault::start(db, start, vault, now()))?;
        index.running.set(applied.alarm.is_some());
        if index.running.get() {
            self.changed.notify_waiters();
        }
        Ok(applied.value)
    }

    pub(crate) fn rotation_due(&self) -> Result<bool, HostError> {
        Ok(self.rotation.0.as_ref().is_some_and(|index| index.running.get()))
    }

    fn apply_rotation(&self, operation: &vault::Rotation) -> Result<Vec<String>, HostError> {
        let vault = self.unlocked()?;
        let step = operation.request(vault)?;
        let ids = self.shard_tx(vault::shard(step), |db, _| vault::apply_shard(db, step))?;
        if let Some((epoch, target)) = operation.visits() {
            for id in &ids {
                self.raw(id, |db| rotation::visit(db, self.model.name(), vault, epoch, target))?;
                barrier("rotation-visit");
            }
        }
        Ok(ids)
    }

    pub(crate) async fn rotate_step(&self) -> Result<(), HostError> {
        let index = self.rotation.index()?;
        let Some(operation) = self.control(|db| Pass::new(now(), 0).next(db))? else {
            index.running.set(false);
            return Ok(());
        };
        self.trace_activity(
            "gesta.key.rotation",
            async {
                let visits = self.apply_rotation(&operation);
                let applied = self.control(|db| operation.finish(db, visits, now()))?;
                index.running.set(applied.alarm.is_some());
                applied.value.result.map(|_| ())
            },
            Result::is_ok,
        )
        .await
    }
}
