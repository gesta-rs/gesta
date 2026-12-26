use std::collections::BTreeMap;

use gesta_core::Json;
use gesta_host::{
    HostError,
    http::{Bootstrap, VaultAdmin},
    rotation::{self, Status},
};
use serde::Serialize;

use crate::{Native, failure};

#[derive(Serialize)]
struct Report<'a> {
    #[serde(flatten)]
    status: Status,
    active: &'a str,
    roots: BTreeMap<&'a str, &'a str>,
}

impl Native {
    /// Run an authenticated vault operation. A start commits its cursor before returning;
    /// the owner's scheduler drives it independently of the operator connection.
    pub async fn vault_admin(&self, request: &VaultAdmin) -> Result<Json, HostError> {
        let status = match request {
            VaultAdmin::Status => self.control(rotation::status)?,
            VaultAdmin::Start(start) => self.rotate_start(start)?,
            VaultAdmin::Bootstrap(page) => {
                let registered = self.bootstrap(page).await?;
                return Ok(serde_json::json!({ "registered": registered }));
            }
        };
        let bindings = self.model.vault().ok_or(HostError::NoVault)?;
        let loaded = self.unlocked()?.roots();
        let active = loaded.active_id();
        let mut roots = BTreeMap::from([(bindings.root_binding(), active)]);
        for (name, root) in bindings.older_bindings().iter().zip(loaded.older()) {
            roots.insert(*name, root.id());
        }
        serde_json::to_value(Report { status, active, roots }).map_err(failure)
    }

    async fn bootstrap(&self, page: &Bootstrap) -> Result<u64, HostError> {
        if page.model != self.model.name()
            || page.namespace != self.namespace()
            || (page.verify && (page.authoritative || !page.ids.is_empty()))
            || (!page.verify && !(1..=100).contains(&page.ids.len()))
        {
            return Err(HostError::RotationConflict);
        }
        let index = self.rotation.index()?;
        // Do not let another import finish an in-flight inventory across a yield. Dropping
        // the future releases this lease but leaves the persistent invalidation in place.
        let _lease = index.importing.try_lock().map_err(|_| HostError::RotationConflict)?;
        for id in &page.ids {
            if self.name_for_id(id)?.is_none() {
                return Err(HostError::RotationConflict);
            }
        }
        let epoch = self.control(rotation::invalidate_inventory)?;
        let mut registered = 0;
        if page.verify {
            self.import_catalog(epoch).await?;
        } else {
            for id in &page.ids {
                if self.import_holder(id, epoch)? {
                    registered += 1;
                } else if page.authoritative {
                    return Err(HostError::RotationConflict);
                }
            }
        }
        self.control(|db| {
            rotation::finish_inventory(db)?;
            if page.verify {
                rotation::verify_inventory(db)?;
            }
            Ok(())
        })?;
        Ok(registered)
    }

    // A caller's list cannot prove completeness. Attestation covers the owner's own catalog
    // through a fixed watermark. New allocations must register before their first insert.
    async fn import_catalog(&self, epoch: u64) -> Result<(), HostError> {
        let mut after = 0;
        let mut through = None;
        loop {
            let (high, rows) = self.inventory_page(after, through)?;
            if rows.is_empty() && after != high {
                return Err(HostError::Corrupt("truncated vault inventory".into()));
            }
            for (seq, id, empty) in rows {
                if !empty {
                    self.import_holder(&id, epoch)?;
                }
                after = seq;
            }
            if after == high {
                return Ok(());
            }
            through = Some(high);
            tokio::task::yield_now().await;
        }
    }

    fn import_holder(&self, id: &str, epoch: u64) -> Result<bool, HostError> {
        if !self.raw(id, |db| rotation::probe(db, self.model.name()))? {
            return Ok(false);
        }
        self.shard_tx(rotation::shard(id), |db, origin| {
            rotation::import_id(db, origin, id, epoch)
        })?;
        Ok(true)
    }
}
