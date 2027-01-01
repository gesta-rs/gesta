//! D1 databases, and the migrations that shape them.

use gesta_iac::{
    Cx, Diff, DiscoveryScope, Evidence, Listed, Observed, Owner, Prior, Provider, ProviderError,
    Resource,
};
use gesta_sqlite_migrations::{MIGRATIONS_TABLE, Migration, check_migration_name, migration_sql};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::api::{Api, ApiError, Request, set};

/// The longest database name gesta derives.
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

/// A migration's file name and SQL (see [`Migration`]).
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

/// A D1 database as the account reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct D1DatabaseAttrs {
    /// The database's UUID (what Worker bindings name).
    pub id: String,
    pub name: String,
    /// `default`, `eu` or `fedramp`.
    #[serde(default)]
    pub jurisdiction: String,
    /// The migrations its `d1_migrations` table records, in the order they were applied.
    #[serde(default)]
    pub migrations: Vec<String>,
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

/// The database a get, list or create answer describes, with no migrations yet. A jurisdiction
/// the answer leaves out is D1's default.
fn attrs_of(json: &Json) -> Option<D1DatabaseAttrs> {
    let text = |key: &str| json.get(key).and_then(Json::as_str);
    Some(D1DatabaseAttrs {
        id: text("uuid")?.to_owned(),
        name: text("name")?.to_owned(),
        jurisdiction: text("jurisdiction").unwrap_or("default").to_owned(),
        migrations: Vec::new(),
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

    /// The migrations `d1_migrations` records, in order: none if nothing created the table yet.
    /// Reads only.
    async fn recorded(&self, id: &str) -> Result<Vec<String>, ApiError> {
        match self.query(id, "SELECT name FROM d1_migrations ORDER BY id").await {
            Ok(rows) => Ok(rows
                .iter()
                .filter_map(|r| r.get("name").and_then(Json::as_str))
                .map(str::to_owned)
                .collect()),
            Err(e) if e.mentions("no such table") => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }

    /// The database by its recorded id, else by its name: whose it is, and its migrations.
    async fn observe(
        &self,
        cx: &Cx,
        props: &D1Database,
        attrs: Option<&D1DatabaseAttrs>,
    ) -> Result<Observed<D1DatabaseAttrs>, ApiError> {
        let derived = props.name.is_none();
        if attrs.is_none() && derived && cx.fresh() {
            return Ok(Observed::Gone);
        }
        let mut found = None;
        if let Some(attrs) = attrs {
            found = self.by_id(&attrs.id).await?.map(|d| (d, Owner::Ours));
        }
        if found.is_none() {
            let name = props.name.clone().unwrap_or_else(|| cx.physical_name(MAX_DATABASE_NAME));
            let owner = if derived { Owner::Ours } else { Owner::Unmarked };
            found = self.by_name(&name).await?.map(|d| (d, owner));
        }
        let Some((mut attrs, owner)) = found else { return Ok(Observed::Gone) };
        attrs.migrations = self.recorded(&attrs.id).await?;
        Ok(Observed::Found { attrs, owner })
    }

    /// Apply the migrations `news` lists that database `id` has not recorded.
    async fn migrate(
        &self,
        db: &mut D1DatabaseAttrs,
        news: &D1Database,
        prior: Option<&D1Database>,
    ) -> Result<(), ProviderError> {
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
        let pending: Vec<&MigrationFile> =
            news.migrations.iter().filter(|f| !db.migrations.contains(&f.name)).collect();
        if pending.is_empty() {
            return Ok(());
        }
        self.query(&db.id, MIGRATIONS_TABLE).await?;
        for file in pending {
            let sql = migration_sql(&file.name, &file.sql).map_err(ProviderError::new)?;
            if let Err(error) = self.query(&db.id, &sql).await {
                // An earlier attempt may have applied it after all (its answer was lost).
                let recorded = self.recorded(&db.id).await?;
                if !recorded.contains(&file.name) {
                    return Err(ProviderError::new(format!("migration {}: {error}", file.name)));
                }
                db.migrations = recorded;
                continue;
            }
            db.migrations.push(file.name.clone());
        }
        Ok(())
    }
}

impl Provider<D1Database> for D1Databases {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "name"];

    /// Databases under a name of the stage's shape: D1 keeps no marker.
    async fn list(
        &self,
        scope: &DiscoveryScope<'_>,
    ) -> Result<Vec<Listed<D1Database>>, ProviderError> {
        let found = self.api.list(&Request::get("/d1/database")).await?;
        Ok(found
            .iter()
            .filter_map(attrs_of)
            .filter(|d| scope.derived(&d.name))
            .map(|d| Listed::new(D1Database::named(&d.name), d, Evidence::Name))
            .collect())
    }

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

    /// Found by its recorded id or by a name derived from its instance id, the database is this
    /// stage's. One under a fixed name carries no marker, so without a record it is
    /// [`Owner::Unmarked`].
    async fn read(
        &self,
        cx: &Cx,
        props: &D1Database,
        attrs: Option<&D1DatabaseAttrs>,
    ) -> Result<Observed<D1DatabaseAttrs>, ProviderError> {
        Ok(self.observe(cx, props, attrs).await?)
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &D1Database,
        prior: Option<Prior<'_, D1Database>>,
    ) -> Result<D1DatabaseAttrs, ProviderError> {
        let name = news.name.clone().unwrap_or_else(|| cx.physical_name(MAX_DATABASE_NAME));
        let what = format!("D1 database {name}");
        let mut db = match self.observe(cx, news, prior.as_ref().map(|p| p.attrs)).await? {
            Observed::Found { attrs, owner } => {
                cx.claim(&what, &owner)?;
                attrs
            }
            Observed::Gone => self.create(cx, news, &name, &what).await?,
        };
        self.migrate(&mut db, news, prior.map(|p| p.props)).await?;
        Ok(db)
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
    /// Create the database `name`. A create that fails may have succeeded (its answer lost), or
    /// met a database someone else just made: either way the listing says which is there.
    async fn create(
        &self,
        cx: &Cx,
        news: &D1Database,
        name: &str,
        what: &str,
    ) -> Result<D1DatabaseAttrs, ProviderError> {
        let mut body = json!({ "name": name });
        if let Some(hint) = &news.location_hint {
            set(&mut body, "primary_location_hint", json!(hint));
        }
        let error = match self.api.call(&Request::post("/d1/database", body)).await {
            Ok(created) => {
                return attrs_of(&created)
                    .ok_or_else(|| ProviderError::new(format!("creating {what}: no uuid")));
            }
            Err(error) => error,
        };
        let Some(found) = self.by_name(name).await? else { return Err(error.into()) };
        let owner = if error.may_have_taken_effect() || news.name.is_none() {
            Owner::Ours
        } else {
            Owner::Unmarked
        };
        cx.claim(what, &owner)?;
        Ok(found)
    }
}
