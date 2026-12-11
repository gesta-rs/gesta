//! D1 databases, and the migrations that shape them.

use std::collections::BTreeSet;

use crucible_core::{MIGRATIONS_TABLE, Migration, check_migration_name, migration_sql};
use crucible_iac::{Cx, Diff, Prior, Provider, ProviderError, Resource};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::api::{Api, ApiError, Request, set};

/// The longest database name crucible derives.
pub const MAX_DATABASE_NAME: usize = 63;

/// A D1 database. Its name is derived (with an instance suffix) unless fixed with
/// [`D1Database::named`]; names are unique per account.
///
/// Its [`migrations`](D1Database::migrations) are applied in order, each once, and recorded by
/// name in `d1_migrations`, the table `wrangler d1 migrations apply` uses, so either tool can
/// apply them. Adding a migration is an update. A migration that was applied cannot change
/// (the update is refused: add another migration instead); one removed from the list is left as
/// it is. As with wrangler, a migration and its record are sent as one query.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct D1Database {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Where to place the primary (`weur`, `enam`, …). Fixed at creation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub migrations: Vec<MigrationFile>,
}

/// A migration's file name and SQL (see [`crucible_core::Migration`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationFile {
    pub name: String,
    pub sql: String,
}

impl D1Database {
    pub fn named(name: impl Into<String>) -> Self {
        Self { name: Some(name.into()), ..Self::default() }
    }

    /// Apply these migrations (e.g. `bank_domain::MIGRATIONS`), in order.
    #[must_use]
    pub fn migrations(mut self, migrations: &[Migration]) -> Self {
        self.migrations = migrations
            .iter()
            .map(|m| MigrationFile { name: m.name.to_owned(), sql: m.sql.to_owned() })
            .collect();
        self
    }

    #[must_use]
    pub fn location_hint(mut self, hint: impl Into<String>) -> Self {
        self.location_hint = Some(hint.into());
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct D1DatabaseAttrs {
    /// The database's UUID (what Worker bindings name).
    pub id: String,
    pub name: String,
}

impl Resource for D1Database {
    const TYPE: &'static str = "Cloudflare.D1Database";
    type Attrs = D1DatabaseAttrs;
}

/// Creates and deletes [`D1Database`]s, and applies their migrations. Only migrations are
/// updated in place; a new name or location is a new database.
#[derive(Clone, Debug)]
pub struct D1Databases {
    pub api: Api,
}

fn attrs_of(json: &Json) -> Option<D1DatabaseAttrs> {
    Some(D1DatabaseAttrs {
        id: json.get("uuid").and_then(Json::as_str)?.to_owned(),
        name: json.get("name").and_then(Json::as_str)?.to_owned(),
    })
}

impl D1Databases {
    async fn by_id(&self, id: &str) -> Result<Option<D1DatabaseAttrs>, ApiError> {
        match self.api.call(&Request::get(format!("/d1/database/{id}"))).await {
            Ok(found) => Ok(attrs_of(&found)),
            Err(e) if e.is_not_found() => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn by_name(&self, name: &str) -> Result<Option<D1DatabaseAttrs>, ApiError> {
        let found = self.api.list(&Request::get("/d1/database").query("name", name)).await?;
        Ok(found.iter().filter_map(attrs_of).find(|d| d.name == name))
    }

    /// Run `sql` (one or more statements) on database `id`; the first statement's rows.
    async fn query(&self, id: &str, sql: &str) -> Result<Vec<Json>, ApiError> {
        let request = Request::post(format!("/d1/database/{id}/query"), json!({ "sql": sql }));
        let result = self.api.call(&request).await?;
        let rows = result.get(0).and_then(|r| r.get("results")).and_then(Json::as_array);
        Ok(rows.cloned().unwrap_or_default())
    }

    async fn applied(&self, id: &str) -> Result<BTreeSet<String>, ApiError> {
        self.query(id, MIGRATIONS_TABLE).await?;
        let rows = self.query(id, "SELECT name FROM d1_migrations ORDER BY id").await?;
        Ok(rows
            .iter()
            .filter_map(|r| r.get("name").and_then(Json::as_str))
            .map(str::to_owned)
            .collect())
    }

    /// Apply the migrations `news` lists that database `id` has not recorded.
    async fn migrate(
        &self,
        id: &str,
        news: &D1Database,
        prior: Option<&D1Database>,
    ) -> Result<(), ProviderError> {
        if news.migrations.is_empty() {
            return Ok(());
        }
        for file in &news.migrations {
            check_migration_name(&file.name).map_err(ProviderError::new)?;
        }
        if let Some(prior) = prior {
            for old in &prior.migrations {
                if news.migrations.iter().any(|new| new.name == old.name && new.sql != old.sql) {
                    return Err(ProviderError::new(format!(
                        "migration {} changed after it was applied; add a new migration instead",
                        old.name
                    )));
                }
            }
        }
        let applied = self.applied(id).await?;
        for file in news.migrations.iter().filter(|f| !applied.contains(&f.name)) {
            let sql = migration_sql(&file.name, &file.sql).map_err(ProviderError::new)?;
            if let Err(error) = self.query(id, &sql).await {
                // An earlier attempt may have applied it after all (its answer was lost).
                if self.applied(id).await?.contains(&file.name) {
                    continue;
                }
                return Err(ProviderError::new(format!("migration {}: {error}", file.name)));
            }
        }
        Ok(())
    }
}

impl Provider<D1Database> for D1Databases {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "name"];

    fn diff(&self, news: &D1Database, olds: &D1Database, _attrs: Option<&D1DatabaseAttrs>) -> Diff {
        if news == olds {
            return Diff::Noop;
        }
        if news.name == olds.name && news.location_hint == olds.location_hint {
            return Diff::Update;
        }
        // A fixed name kept across the replace cannot exist twice.
        let same_fixed_name = news.name.is_some() && news.name == olds.name;
        Diff::Replace { delete_first: same_fixed_name }
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &D1Database,
        prior: Option<Prior<'_, D1Database>>,
    ) -> Result<D1DatabaseAttrs, ProviderError> {
        let attrs = self.ensure(cx, news, prior.as_ref()).await?;
        self.migrate(&attrs.id, news, prior.map(|p| p.props)).await?;
        Ok(attrs)
    }

    async fn delete(
        &self,
        cx: &Cx,
        props: &D1Database,
        attrs: Option<&D1DatabaseAttrs>,
    ) -> Result<(), ProviderError> {
        let id = match attrs {
            Some(attrs) => attrs.id.clone(),
            None => {
                let name =
                    props.name.clone().unwrap_or_else(|| cx.physical_name(MAX_DATABASE_NAME));
                match self.by_name(&name).await? {
                    Some(found) => found.id,
                    None => return Ok(()),
                }
            }
        };
        match self.api.call(&Request::delete(format!("/d1/database/{id}"))).await {
            Ok(_) => Ok(()),
            Err(e) if e.is_not_found() => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

impl D1Databases {
    /// Find the database (by its recorded id, then by name), or create it.
    async fn ensure(
        &self,
        cx: &Cx,
        news: &D1Database,
        prior: Option<&Prior<'_, D1Database>>,
    ) -> Result<D1DatabaseAttrs, ProviderError> {
        if let Some(prior) = prior
            && let Some(found) = self.by_id(&prior.attrs.id).await?
        {
            return Ok(found);
        }
        let name = news.name.clone().unwrap_or_else(|| cx.physical_name(MAX_DATABASE_NAME));
        if let Some(found) = self.by_name(&name).await? {
            return Ok(found);
        }
        let mut body = json!({ "name": name });
        if let Some(hint) = &news.location_hint {
            set(&mut body, "primary_location_hint", json!(hint));
        }
        match self.api.call(&Request::post("/d1/database", body)).await {
            Ok(created) => attrs_of(&created)
                .ok_or_else(|| ProviderError::new(format!("creating D1 database {name}: no uuid"))),
            // An earlier attempt may have created it after all.
            Err(e) => match self.by_name(&name).await? {
                Some(found) => Ok(found),
                None => Err(e.into()),
            },
        }
    }
}
