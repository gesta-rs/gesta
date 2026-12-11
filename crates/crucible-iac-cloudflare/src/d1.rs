//! D1 databases.

use crucible_iac::{Cx, Diff, Prior, Provider, ProviderError, Resource};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::api::{Api, ApiError, Request, set};

/// The longest database name crucible derives.
pub const MAX_DATABASE_NAME: usize = 63;

/// A D1 database. Its name is derived (with an instance suffix) unless fixed with
/// [`D1Database::named`]; names are unique per account.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct D1Database {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Where to place the primary (`weur`, `enam`, …). Fixed at creation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location_hint: Option<String>,
}

impl D1Database {
    pub fn named(name: impl Into<String>) -> Self {
        Self { name: Some(name.into()), location_hint: None }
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

/// Creates and deletes [`D1Database`]s. Nothing about a database is updated in place.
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
}

impl Provider<D1Database> for D1Databases {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "name"];

    fn diff(&self, news: &D1Database, olds: &D1Database, _attrs: Option<&D1DatabaseAttrs>) -> Diff {
        if news == olds {
            return Diff::Noop;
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
