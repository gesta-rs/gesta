//! Cloudflare Secrets Store: the account's store, and secrets crucible keeps in it.
//!
//! An account has one store. Values are written and never read back, so a [`StoreSecret`]'s
//! props hold only its value's hash ([`Secret`]), and a new hash is an update that sends the new
//! value.

use std::time::Duration;

use crucible_iac::{Cx, Diff, Handle, Input, Prior, Provider, ProviderError, Resource, Secret};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::api::{Api, ApiError, Request};

/// The longest store or secret name crucible derives.
pub const MAX_STORE_SECRET_NAME: usize = 63;

/// The largest value Secrets Store holds, in bytes.
pub const MAX_STORE_SECRET_BYTES: usize = 65_536;

const STORES: &str = "/secrets_store/stores";

/// Reads of a new or changed secret before giving up on it becoming active, 500 ms apart.
const ACTIVE_POLLS: u32 = 20;
const ACTIVE_POLL: Duration = Duration::from_millis(500);

/// The account's Secrets Store.
///
/// An account has at most one store, so a store already in the account is adopted, and crucible
/// never deletes an adopted store. Otherwise one is created, named [`SecretsStore::named`] or
/// derived from the stack, stage and id; deleting it is refused while it holds secrets this
/// stage did not make. The name only matters when the store is created: changing it later
/// renames nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretsStore {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl SecretsStore {
    pub fn named(name: impl Into<String>) -> Self {
        Self { name: Some(name.into()) }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretsStoreAttrs {
    /// What secrets and Worker bindings name.
    pub id: String,
    pub name: String,
    /// The store was in the account already: crucible never deletes it.
    pub adopted: bool,
}

impl Resource for SecretsStore {
    const TYPE: &'static str = "Cloudflare.SecretsStore";
    type Attrs = SecretsStoreAttrs;
}

/// Adopts, creates and deletes the [`SecretsStore`].
#[derive(Clone, Debug)]
pub struct SecretsStores {
    pub api: Api,
}

/// A store or secret as a listing describes it.
#[derive(Debug, Deserialize)]
struct Listed {
    id: String,
    name: String,
    #[serde(default)]
    status: String,
}

fn listed(items: Vec<Json>) -> Vec<Listed> {
    items.into_iter().filter_map(|item| serde_json::from_value(item).ok()).collect()
}

impl SecretsStores {
    async fn stores(&self) -> Result<Vec<Listed>, ApiError> {
        Ok(listed(self.api.list(&Request::get(STORES)).await?))
    }

    /// The store to use among `stores`: the recorded one if it is still there, else the
    /// account's store (there is at most one).
    fn pick(
        stores: Vec<Listed>,
        ours: &str,
        prior: Option<&SecretsStoreAttrs>,
    ) -> Option<SecretsStoreAttrs> {
        let recorded = prior.and_then(|p| stores.iter().position(|s| s.id == p.id));
        let store = stores.into_iter().nth(recorded.unwrap_or(0))?;
        let adopted = match prior {
            Some(p) if p.id == store.id => p.adopted,
            // A store named as this one creates it is one an earlier, interrupted run made.
            _ => store.name != ours,
        };
        Some(SecretsStoreAttrs { id: store.id, name: store.name, adopted })
    }
}

impl Provider<SecretsStore> for SecretsStores {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "name", "adopted"];

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &SecretsStore,
        prior: Option<Prior<'_, SecretsStore>>,
    ) -> Result<SecretsStoreAttrs, ProviderError> {
        let ours = news.name.clone().unwrap_or_else(|| cx.physical_name(MAX_STORE_SECRET_NAME));
        let prior = prior.map(|p| p.attrs);
        if let Some(store) = Self::pick(self.stores().await?, &ours, prior) {
            return Ok(store);
        }
        let created = self.api.call(&Request::post(STORES, json!({ "name": ours }))).await;
        // Whatever the answer (lost, or the account gained a store meanwhile), the listing says
        // which store there is.
        match Self::pick(self.stores().await?, &ours, prior) {
            Some(store) => Ok(store),
            None => Err(match created {
                Err(e) => e.into(),
                Ok(_) => {
                    ProviderError::new(format!("Secrets Store {ours} was created but not listed"))
                }
            }),
        }
    }

    async fn delete(
        &self,
        cx: &Cx,
        props: &SecretsStore,
        attrs: Option<&SecretsStoreAttrs>,
    ) -> Result<(), ProviderError> {
        let (id, name) = match attrs {
            Some(attrs) if attrs.adopted => return Ok(()),
            Some(attrs) => (attrs.id.clone(), attrs.name.clone()),
            None => {
                // A create that was never recorded: only a store with the name it used is ours.
                let ours =
                    props.name.clone().unwrap_or_else(|| cx.physical_name(MAX_STORE_SECRET_NAME));
                match self.stores().await?.into_iter().find(|s| s.name == ours) {
                    Some(store) => (store.id, store.name),
                    None => return Ok(()),
                }
            }
        };
        let base = format!("{STORES}/{id}");
        let held = match self.api.call(&Request::get(format!("{base}/secrets"))).await {
            Ok(page) => page.as_array().map_or(0, Vec::len),
            Err(e) if e.is_not_found() => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let refusal = || {
            ProviderError::new(format!(
                "Secrets Store {name} still holds secrets this stage did not make, so crucible \
                 keeps it; delete them, or destroy the stages that use the store, then try again"
            ))
        };
        if held > 0 {
            return Err(refusal());
        }
        match self.api.call(&Request::delete(base)).await {
            Ok(_) => Ok(()),
            Err(e) if e.is_not_found() => Ok(()),
            // A secret landed since the check.
            Err(e) if e.status == 409 => Err(refusal()),
            Err(e) => Err(e.into()),
        }
    }
}

/// A secret in a [`SecretsStore`], bound into Workers with
/// [`WorkerScript::store_secret`](crate::WorkerScript::store_secret).
///
/// Its name is derived from the stack, stage and id unless fixed with [`StoreSecret::name`];
/// names are unique in a store, and a secret cannot be renamed, so a new name replaces it. Its
/// value can be up to 65,536 bytes ([`MAX_STORE_SECRET_BYTES`]). Scopes say which products may
/// read it: `workers` by default.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoreSecret {
    /// The store's id.
    pub store: Input<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub value: Secret,
    /// Sorted, as the API requires.
    pub scopes: Vec<String>,
}

impl StoreSecret {
    /// A secret in `store` holding `value`, readable by Workers.
    pub fn new(store: &Handle<SecretsStore>, value: Secret) -> Self {
        Self { store: store.output("id"), name: None, value, scopes: vec!["workers".into()] }
    }

    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// The products that may read the secret (`workers`, `ai_gateway`, ...).
    #[must_use]
    pub fn scopes(mut self, scopes: &[&str]) -> Self {
        self.scopes = sorted(scopes.iter().map(|s| (*s).to_owned()).collect());
        self
    }
}

fn sorted(mut scopes: Vec<String>) -> Vec<String> {
    scopes.sort();
    scopes.dedup();
    scopes
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreSecretAttrs {
    pub id: String,
    /// What Worker bindings name.
    pub name: String,
    pub store_id: String,
    /// The hash of the value last set ([`Secret::sha256`]).
    pub value_sha256: String,
}

impl Resource for StoreSecret {
    const TYPE: &'static str = "Cloudflare.StoreSecret";
    type Attrs = StoreSecretAttrs;
}

/// Creates, updates and deletes [`StoreSecret`]s.
#[derive(Clone, Debug)]
pub struct StoreSecrets {
    pub api: Api,
}

impl StoreSecrets {
    /// The secret named `name` in `store`.
    async fn find(&self, store: &str, name: &str) -> Result<Option<Listed>, ApiError> {
        let request = Request::get(format!("{STORES}/{store}/secrets"))
            .query("search", name)
            .query("order", "name");
        Ok(listed(self.api.list(&request).await?).into_iter().find(|s| s.name == name))
    }

    async fn get(&self, store: &str, id: &str) -> Result<Option<Listed>, ApiError> {
        match self.api.call(&Request::get(format!("{STORES}/{store}/secrets/{id}"))).await {
            Ok(found) => Ok(serde_json::from_value(found).ok()),
            Err(e) if e.is_not_found() => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Wait until a new or changed secret is no longer pending: Workers cannot bind it before.
    async fn await_active(&self, store: &str, id: &str, name: &str) -> Result<(), ProviderError> {
        for attempt in 0..ACTIVE_POLLS {
            if attempt > 0 {
                self.api.pause(ACTIVE_POLL).await;
            }
            match self.get(store, id).await? {
                Some(secret) if secret.status != "pending" => return Ok(()),
                Some(_) => {}
                None => {
                    return Err(ProviderError::new(format!(
                        "store secret {name} disappeared while waiting for it to become active"
                    )));
                }
            }
        }
        Err(ProviderError::new(format!(
            "store secret {name} is still pending after {} s",
            (ACTIVE_POLL * ACTIVE_POLLS).as_secs()
        )))
    }
}

impl Provider<StoreSecret> for StoreSecrets {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "name", "store_id"];

    fn diff(
        &self,
        news: &StoreSecret,
        olds: &StoreSecret,
        _attrs: Option<&StoreSecretAttrs>,
    ) -> Diff {
        if news.store != olds.store || news.name != olds.name {
            // A secret cannot be renamed or moved. The new one has another name or store, so
            // both can exist while Workers move over.
            Diff::Replace { delete_first: false }
        } else {
            Diff::of(news, olds)
        }
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &StoreSecret,
        prior: Option<Prior<'_, StoreSecret>>,
    ) -> Result<StoreSecretAttrs, ProviderError> {
        let name = news.name.clone().unwrap_or_else(|| cx.physical_name(MAX_STORE_SECRET_NAME));
        let store = news.store.get()?.clone();
        let value = news.value.reveal().map_err(|e| ProviderError::new(e.to_string()))?;
        if value.len() > MAX_STORE_SECRET_BYTES {
            return Err(ProviderError::new(format!(
                "store secret {name} holds {} bytes; Secrets Store takes at most \
                 {MAX_STORE_SECRET_BYTES}",
                value.len()
            )));
        }
        let scopes = sorted(news.scopes.clone());
        let recorded = prior.as_ref().filter(|p| p.attrs.store_id == store && p.attrs.name == name);

        // Observe: by the recorded id, else by name.
        let mut found = match recorded {
            Some(p) => self.get(&store, &p.attrs.id).await?,
            None => None,
        };
        if found.is_none() {
            found = self.find(&store, &name).await?;
        }

        // Ensure: create it, or find it again if the create's answer was lost.
        let base = format!("{STORES}/{store}/secrets");
        let (id, sent) = match found {
            Some(secret) => (secret.id, false),
            None => {
                let body = json!([{
                    "name": name,
                    "value": value,
                    "scopes": scopes,
                    "comment": format!("crucible {}/{} {}", cx.stack(), cx.stage(), cx.fqn()),
                }]);
                let created = self.api.call(&Request::post(base.clone(), body)).await;
                let id = created.as_ref().ok().and_then(|c| c.get(0)?.get("id")?.as_str());
                match id {
                    Some(id) => (id.to_owned(), true),
                    None => match self.find(&store, &name).await? {
                        Some(secret) => (secret.id, false),
                        None => {
                            return Err(match created {
                                Err(e) => e.into(),
                                Ok(_) => ProviderError::new(format!(
                                    "store secret {name} was created but not listed"
                                )),
                            });
                        }
                    },
                }
            }
        };

        // Sync: values cannot be read back, so send the value unless this run just did or the
        // recorded hash says it is already there.
        let current = recorded.is_some_and(|p| {
            p.attrs.id == id
                && p.attrs.value_sha256 == news.value.sha256()
                && sorted(p.props.scopes.clone()) == scopes
        });
        if !sent && !current {
            let patch = json!({ "value": value, "scopes": scopes });
            self.api.call(&Request::patch(format!("{base}/{id}"), patch)).await?;
        }
        self.await_active(&store, &id, &name).await?;
        Ok(StoreSecretAttrs {
            id,
            name,
            store_id: store,
            value_sha256: news.value.sha256().to_owned(),
        })
    }

    async fn delete(
        &self,
        cx: &Cx,
        props: &StoreSecret,
        attrs: Option<&StoreSecretAttrs>,
    ) -> Result<(), ProviderError> {
        let (store, id) = match attrs {
            Some(attrs) => (attrs.store_id.clone(), attrs.id.clone()),
            None => {
                let store = props.store.get()?.clone();
                let name =
                    props.name.clone().unwrap_or_else(|| cx.physical_name(MAX_STORE_SECRET_NAME));
                match self.find(&store, &name).await {
                    Ok(Some(secret)) => (store, secret.id),
                    Ok(None) => return Ok(()),
                    Err(e) if e.is_not_found() => return Ok(()),
                    Err(e) => return Err(e.into()),
                }
            }
        };
        match self.api.call(&Request::delete(format!("{STORES}/{store}/secrets/{id}"))).await {
            Ok(_) => Ok(()),
            Err(e) if e.is_not_found() => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_name_or_store_is_a_new_secret_and_a_new_value_an_update() {
        let provider = StoreSecrets { api: Api::new(crate::api::Http::new(None, None)) };
        let secret = StoreSecret {
            store: "store-1".into(),
            name: None,
            value: Secret::new("KEY", "one"),
            scopes: vec!["workers".into()],
        };
        let diff = |news: &StoreSecret| provider.diff(news, &secret, None);
        assert_eq!(diff(&secret.clone()), Diff::Noop);
        let rotated = StoreSecret { value: Secret::new("KEY", "two"), ..secret.clone() };
        assert_eq!(diff(&rotated), Diff::Update);
        assert_eq!(diff(&secret.clone().scopes(&["workers", "ai_gateway"])), Diff::Update);
        assert_eq!(diff(&secret.clone().name("fixed")), Diff::Replace { delete_first: false });
        let moved = StoreSecret { store: "store-2".into(), ..secret.clone() };
        assert_eq!(diff(&moved), Diff::Replace { delete_first: false });
    }

    #[test]
    fn scopes_are_sent_sorted() {
        let secret = StoreSecret {
            store: "store-1".into(),
            name: None,
            value: Secret::new("KEY", "one"),
            scopes: Vec::new(),
        };
        assert_eq!(
            secret.scopes(&["workers", "ai_gateway", "workers"]).scopes,
            ["ai_gateway", "workers"]
        );
    }
}
