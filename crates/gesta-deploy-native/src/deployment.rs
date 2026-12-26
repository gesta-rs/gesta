use std::collections::{BTreeMap, BTreeSet};

use gesta_core::{BindingKind, Manifest, Model};
use gesta_host::{HostError, SqlError, rotation::Status, vault::Unlocked};
use gesta_native::{Native, Stage};
use rusqlite::{Connection, OptionalExtension as _};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::message;

#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Ring {
    pub active: String,
    pub older: BTreeSet<String>,
}

impl Ring {
    pub fn contains(&self, key: &str) -> bool {
        self.active == key || self.older.contains(key)
    }

    fn keys(&self) -> impl Iterator<Item = &String> {
        std::iter::once(&self.active).chain(&self.older)
    }
}

// Contract facts are cumulative. The current manifest alone cannot distinguish a rollback
// followed by a restore from a new declaration with the same name and a different address.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Record {
    namespace: String,
    manifest: Manifest,
    views: BTreeMap<String, Option<u32>>,
    routes: BTreeMap<String, BTreeSet<String>>,
    stores: BTreeMap<String, Value>,
    supplied: BTreeSet<String>,
    signing: Ring,
    vault: Option<Ring>,
    epoch: u64,
    retired_by: Option<String>,
}

pub(super) struct Deployment(String);

impl Deployment {
    pub fn prepare(
        stage: &Stage,
        model: &Model,
        manifest: Manifest,
        resources: Value,
        signing: Ring,
        vault: Option<&Unlocked>,
    ) -> Result<Self, String> {
        let db = stage.catalog();
        if stage.fresh() {
            db.execute_batch(
                "CREATE TABLE IF NOT EXISTS deployment (
                id INTEGER PRIMARY KEY CHECK(id=1), active TEXT, pending TEXT,
                CHECK(active IS NOT NULL OR pending IS NOT NULL))",
            )
            .map_err(message)?;
        }
        let (active, pending): (Option<String>, Option<String>) = db
            .query_row("SELECT active,pending FROM deployment WHERE id=1", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()
            .map_err(message)?
            .unwrap_or_default();
        if stage.fresh() != active.is_none() {
            return Err("missing or inconsistent deployment record".into());
        }
        let previous: Option<Record> =
            active.as_deref().map(serde_json::from_str).transpose().map_err(message)?;
        let mut record = Record {
            namespace: stage.namespace().into(),
            views: manifest.views.iter().map(|v| (v.clone(), model.split(v))).collect(),
            routes: BTreeMap::new(),
            manifest,
            stores: serde_json::from_value(resources).map_err(message)?,
            supplied: BTreeSet::new(),
            signing,
            vault: vault.map(|vault| Ring {
                active: vault.roots().active_id().to_owned(),
                older: vault.roots().older().iter().map(|root| root.id().to_owned()).collect(),
            }),
            epoch: 0,
            retired_by: None,
        };
        record.supplied.extend(record.stores.keys().cloned());
        for binding in &record.manifest.bindings {
            if binding.kind != BindingKind::Secret {
                for user in &binding.used_by {
                    record.routes.entry(user.clone()).or_default().insert(binding.name.clone());
                }
            }
        }
        if let Some(old) = previous {
            record.upgrade(old, || stage.rotation_status().map_err(message))?;
        }
        let text = serde_json::to_string(&record).map_err(message)?;
        if let Some(pending) = pending {
            if pending != text {
                return Err(
                    "a different native deployment is pending; resume it with the same plan".into(),
                );
            }
        } else {
            db.execute(
                "INSERT INTO deployment(id,pending) VALUES(1,?1)
                        ON CONFLICT(id) DO UPDATE SET pending=excluded.pending",
                [&text],
            )
            .map_err(message)?;
        }
        Ok(Self(text))
    }

    pub fn activate(self, host: &Native) -> Result<(), String> {
        host.activate_with(|db| {
            let changed = db
                .execute(
                    "UPDATE deployment SET active=pending,pending=NULL WHERE id=1 AND pending=?1",
                    [&self.0],
                )
                .map_err(|e| SqlError(message(e)))?;
            if changed != 1 {
                return Err(HostError::Sql(SqlError(
                    "deployment plan changed before activation".into(),
                )));
            }
            Ok(())
        })
        .map_err(message)
    }
}

pub(super) fn active_namespace(db: &Connection, model: &str) -> Result<String, String> {
    let text: String = db
        .query_row("SELECT active FROM deployment WHERE id=1 AND pending IS NULL", [], |row| {
            row.get(0)
        })
        .map_err(message)?;
    let record: Record = serde_json::from_str(&text).map_err(message)?;
    if record.manifest.model != model {
        return Err("unexpected stage model".into());
    }
    Ok(record.namespace)
}

impl Record {
    fn upgrade(
        &mut self,
        old: Record,
        status: impl FnOnce() -> Result<Status, String>,
    ) -> Result<(), String> {
        if self.namespace != old.namespace
            || self.manifest.model != old.manifest.model
            || self.manifest.wire_rev != old.manifest.wire_rev
        {
            return Err("stage namespace, model or wire revision changed".into());
        }
        if !self.signing.contains(&old.signing.active) {
            return Err("retain the previous signing key in GESTA_TOKEN_OLDER".into());
        }
        self.epoch = old.epoch;
        self.retired_by = old.retired_by;
        match (&old.vault, &self.vault) {
            (None, None) => {}
            (Some(previous), Some(current)) => {
                if previous.keys().any(|id| self.signing.contains(id))
                    || old.signing.keys().any(|id| current.contains(id))
                {
                    return Err("signing and vault keys must be independent".into());
                }
                let proof = status()?;
                if proof.model != self.manifest.model
                    || proof.namespace != self.namespace
                    || proof.epoch < self.epoch
                {
                    return Err("vault coordinator does not match the active stage".into());
                }
                if !proof.run.is_empty() && !proof.complete && proof.target != current.active {
                    return Err("cannot change roots during a vault rotation".into());
                }
                if !current.contains(&previous.active) {
                    return Err("retain the previous active vault root".into());
                }
                let changed = previous.active != current.active;
                if previous.older.iter().any(|id| !current.contains(id)) {
                    if changed
                        || !proof.complete
                        || proof.inventory_unverified
                        || proof.failure.is_some()
                        || proof.target != current.active
                        || proof.epoch <= self.epoch
                        || gesta_core::check_run(&proof.run).is_err()
                        || self.retired_by.as_ref() == Some(&proof.run)
                    {
                        return Err("dropping a vault root requires an unchanged active root and a fresh, complete, verified rotation".into());
                    }
                    self.epoch = proof.epoch;
                    self.retired_by = Some(proof.run);
                } else if changed || current.older != previous.older {
                    // A completion from before this overlap cannot authorize its removal.
                    self.epoch = proof.epoch;
                }
            }
            _ => return Err("cannot add or remove the vault of an existing stage".into()),
        }
        for (name, count) in old.views {
            if *self.views.entry(name.clone()).or_insert(count) != count {
                return Err(format!("view {name} changed partition count"));
            }
        }
        for (user, bindings) in old.routes {
            match self.routes.entry(user.clone()) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(bindings);
                }
                std::collections::btree_map::Entry::Occupied(entry) => {
                    if !bindings.is_subset(entry.get()) {
                        return Err(format!("{user} changed persistent bindings"));
                    }
                }
            }
        }
        for (name, identity) in old.stores {
            if let Some(new) = self.stores.get(&name) {
                compatible(&name, &identity, new)?;
            } else {
                self.stores.insert(name, identity);
            }
        }
        Ok(())
    }
}

fn compatible(name: &str, old: &Value, new: &Value) -> Result<(), String> {
    if old == new {
        return Ok(());
    }
    if let (Some(a), Some(b)) = (old.as_object(), new.as_object())
        && a.len() == b.len()
        && a.iter().all(|(k,v)| match (k.as_str(), b.get(k)) {
            ("migrations", Some(other)) => matches!((v.as_array(), other.as_array()), (Some(prefix), Some(next)) if next.starts_with(prefix)),
            (_, other) => Some(v) == other,
        }) { return Ok(()); }
    Err(format!("binding {name} changed store identity or applied migration prefix"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn record() -> Record {
        Record {
            namespace: "stage".into(),
            manifest: Model::builder("Test").build().unwrap().manifest(),
            views: BTreeMap::new(),
            routes: BTreeMap::new(),
            stores: BTreeMap::new(),
            supplied: BTreeSet::new(),
            signing: Ring { active: "signer".into(), older: BTreeSet::new() },
            vault: None,
            epoch: 0,
            retired_by: None,
        }
    }

    #[test]
    fn temporarily_absent_view_keeps_its_partition_count() {
        let mut initial = record();
        initial.views.insert("Balances".into(), Some(8));
        let mut rollback = record();
        rollback.upgrade(initial, || unreachable!()).unwrap();
        let mut restored = record();
        restored.views.insert("Balances".into(), Some(4));
        assert!(restored.upgrade(rollback, || unreachable!()).is_err());
    }

    #[test]
    fn retiring_more_roots_cannot_reuse_the_same_completed_pass() {
        let roots = |older: &[&str]| {
            Some(Ring {
                active: "new".into(),
                older: older.iter().map(|s| (*s).to_owned()).collect(),
            })
        };
        let proof = || {
            Ok(Status {
                model: "Test".into(),
                namespace: "stage".into(),
                run: "rotate".into(),
                epoch: 2,
                source: "old".into(),
                target: "new".into(),
                advanced: gesta_host::rotation::SHARDS,
                scanned: gesta_host::rotation::SHARDS,
                complete: true,
                inventory_unverified: false,
                failure: None,
            })
        };
        let mut old = record();
        old.vault = roots(&["old", "oldest"]);
        let mut next = record();
        next.vault = roots(&["old"]);
        next.upgrade(old, proof).unwrap();
        let mut last = record();
        last.vault = roots(&[]);
        assert!(last.upgrade(next, proof).is_err());
    }

    #[test]
    fn append_only_migrations_cannot_mask_a_rebind() {
        let stores = |db, history| json!({"database": db, "migrations": history});
        let old = stores("ledger", json!([["one.sql", "a"], ["two.sql", "b"]]));
        let next = json!([["one.sql", "a"], ["two.sql", "b"], ["three.sql", "c"]]);
        compatible("DB", &old, &stores("ledger", next.clone())).unwrap();
        assert!(compatible("DB", &old, &stores("new", next)).is_err());
        for history in [
            json!([["one.sql", "a"]]),
            json!([["two.sql", "b"], ["one.sql", "a"]]),
            json!([["one.sql", "a"], ["two.sql", "c"]]),
        ] {
            assert!(compatible("DB", &old, &stores("ledger", history)).is_err());
        }
    }
}
