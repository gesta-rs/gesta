//! Native bindings. Each local binding owns a separate, catalogued SQLite store.

mod blobs;
mod fetch;
#[cfg(feature = "postgres")]
mod postgres;
mod queue;
mod sqlite;

use std::{
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use gesta_core::{BindingKind, Dialect, Json, Queued, Statement};
use gesta_host::{
    HostError, Lane, LaneReport,
    archive::sha256_hex,
    driver::delivery::{self, Route},
    projections::{self, Schema},
};
use gesta_sqlite_migrations::Migration;
use rusqlite::Connection;
use serde_json::json;

use crate::{Stage, failure};

pub use blobs::Blobs;
pub use fetch::NativeFetch;
#[cfg(feature = "postgres")]
pub use postgres::Postgres;
pub use queue::QueueFailure;
pub use sqlite::Sqlite;

/// A consumer supplies a transaction for its ledger. Dedupe by `Queued::id`: if the
/// process stops before the spool commit the transaction will be submitted again.
pub type Consumer = fn(&Queued) -> Result<Vec<Statement>, String>;

enum Store {
    Sqlite(&'static [Migration]),
    Queue {
        ledger: String,
        consumer: Consumer,
    },
    Archive(Blobs),
    Recorder(&'static str),
    #[cfg(feature = "postgres")]
    Postgres(String),
}

/// Retain duplicates until manifest validation has reported all binding diagnostics.
#[derive(Default)]
#[must_use]
pub struct Plan(Vec<(String, Store)>);

impl Plan {
    pub fn sqlite(mut self, name: &str, migrations: &'static [Migration]) -> Self {
        self.0.push((name.into(), Store::Sqlite(migrations)));
        self
    }

    pub fn queue(mut self, name: &str, ledger: &str, consumer: Consumer) -> Self {
        self.0.push((name.into(), Store::Queue { ledger: ledger.into(), consumer }));
        self
    }

    pub fn archive(mut self, name: &str) -> Self {
        self.0.push((name.into(), Store::Archive(Blobs::default())));
        self
    }

    /// A keeper can be registered before provisioning. Its connection is set by `open`.
    pub fn blobs(&self) -> Option<Blobs> {
        self.0.iter().find_map(|(_, store)| match store {
            Store::Archive(blobs) => Some(blobs.clone()),
            _ => None,
        })
    }

    pub fn recorder(mut self, name: &str, schema: &'static str) -> Self {
        self.0.push((name.into(), Store::Recorder(schema)));
        self
    }

    #[cfg(feature = "postgres")]
    pub fn postgres(mut self, name: &str, url: &str) -> Self {
        self.0.push((name.into(), Store::Postgres(url.into())));
        self
    }

    pub fn declarations(&self) -> Vec<(String, BindingKind)> {
        self.0
            .iter()
            .filter_map(|(name, store)| {
                let kind = match store {
                    Store::Sqlite(_) => BindingKind::Sql(Dialect::Sqlite),
                    Store::Queue { .. } => BindingKind::Queue,
                    Store::Archive(_) => BindingKind::BlobStore,
                    Store::Recorder(_) => return None,
                    #[cfg(feature = "postgres")]
                    Store::Postgres(_) => BindingKind::Sql(Dialect::Postgres),
                };
                Some((name.clone(), kind))
            })
            .collect()
    }

    pub fn validate(&self) -> Result<(), HostError> {
        let mut names = BTreeSet::new();
        let mut archive = false;
        for (name, store) in &self.0 {
            if name.trim().is_empty() || !names.insert(name) {
                return Err(failure(format!("empty or duplicate resource name {name:?}")));
            }
            match store {
                Store::Sqlite(migrations) => sqlite::validate(migrations)?,
                Store::Archive(_) => {
                    if archive {
                        return Err(failure("only one archive is supported"));
                    }
                    archive = true;
                }
                Store::Queue { ledger, .. } => {
                    if !self
                        .0
                        .iter()
                        .any(|(key, value)| key == ledger && matches!(value, Store::Sqlite(_)))
                    {
                        return Err(failure(format!("queue {name} needs SQLite ledger {ledger}")));
                    }
                }
                Store::Recorder(_) => (),
                #[cfg(feature = "postgres")]
                Store::Postgres(url) => {
                    Postgres::parse(url)?;
                }
            }
        }
        Ok(())
    }

    /// Nonsecret deployment evidence. Ordered migration hashes cover both name and SQL.
    pub fn identity(&self) -> Json {
        Json::Object(self.0.iter().map(|(name, store)| {
            let value = match store {
                Store::Sqlite(migrations) => json!({"kind":"sqlite", "migrations": migrations.iter().map(|m| json!([m.name,sha256_hex(m.sql.as_bytes())])).collect::<Vec<_>>() }),
                Store::Queue { ledger, .. } => json!({"kind":"queue", "ledger":ledger}),
                Store::Archive(_) => json!({"kind":"archive"}),
                Store::Recorder(schema) => json!({"kind":"recorder", "schema":sha256_hex(schema.as_bytes())}),
                #[cfg(feature = "postgres")]
                Store::Postgres(url) => json!({"kind":"postgres", "endpoint": Postgres::parse(url).ok().map(|db| db.identity())}),
            };
            (name.clone(), value)
        }).collect())
    }

    /// Open only after the deployment has committed its pending identity.
    pub fn open(self, stage: &Stage) -> Result<Resources, HostError> {
        self.validate()?;
        let mut stores = Stores::default();
        for (name, store) in self.0 {
            match store {
                Store::Sqlite(migrations) => {
                    let db = Sqlite::open(stage, &name, migrations)?;
                    stores.sqlite.insert(name, db);
                }
                Store::Queue { ledger, consumer } => {
                    let spool = queue::Spool::open(stage, &name, ledger, consumer)?;
                    stores.queues.insert(name, spool);
                }
                Store::Archive(blobs) => {
                    blobs.open(stage, &name)?;
                    stores.archive = Some(blobs);
                }
                Store::Recorder(schema) => {
                    let conn = stage.store(&format!("recorder:{name}"), schema)?;
                    stores.recorders.insert(name, Rc::new(conn));
                }
                #[cfg(feature = "postgres")]
                Store::Postgres(url) => {
                    stores.postgres.insert(name, Postgres::parse(&url)?);
                }
            }
        }
        Ok(Resources(Rc::new(stores)))
    }
}

#[derive(Default)]
struct Stores {
    sqlite: BTreeMap<String, Sqlite>,
    queues: BTreeMap<String, queue::Spool>,
    archive: Option<Blobs>,
    recorders: BTreeMap<String, Rc<Connection>>,
    #[cfg(feature = "postgres")]
    postgres: BTreeMap<String, Postgres>,
}

#[derive(Clone, Default)]
pub struct Resources(Rc<Stores>);

impl Resources {
    pub fn archive(&self) -> Option<&Blobs> {
        self.0.archive.as_ref()
    }

    pub fn recorder(&self, name: &str) -> Result<Rc<Connection>, HostError> {
        self.0
            .recorders
            .get(name)
            .cloned()
            .ok_or_else(|| failure(format!("unknown recorder {name}")))
    }

    pub fn sqlite(&self, name: &str) -> Result<&Sqlite, HostError> {
        self.0.sqlite.get(name).ok_or_else(|| failure(format!("unknown SQLite binding {name}")))
    }

    #[cfg(feature = "postgres")]
    pub fn postgres(&self, name: &str) -> Result<&Postgres, HostError> {
        self.0.postgres.get(name).ok_or_else(|| failure(format!("unknown Postgres binding {name}")))
    }

    pub(crate) async fn deliver(
        &self,
        host: &crate::Native,
        route: Route<'_>,
        lane: &Lane,
    ) -> LaneReport {
        let model = &host.model;
        match route {
            Route::Queue(name) => match self.0.queues.get(&name) {
                Some(spool) => spool.accept(lane),
                None => LaneReport::failed(lane, format!("unknown queue {name}"), true),
            },
            Route::Sqlite(name) => match self.sqlite(&name) {
                Ok(db) => {
                    let schema = Schema { dialect: Dialect::Sqlite, setup: model.setup(&name) };
                    projections::apply_lane_observed(db, &schema, lane, |entries| {
                        host.batch(lane, entries)
                    })
                    .await
                }
                Err(e) => LaneReport::failed(lane, e.to_string(), true),
            },
            #[cfg(feature = "postgres")]
            Route::Postgres(name) => match self.postgres(&name) {
                Ok(db) => {
                    let schema = Schema { dialect: Dialect::Postgres, setup: model.setup(&name) };
                    projections::apply_lane_observed(db, &schema, lane, |entries| {
                        host.batch(lane, entries)
                    })
                    .await
                }
                Err(e) => LaneReport::failed(lane, e.to_string(), true),
            },
            _ => delivery::unknown(lane),
        }
    }
}
