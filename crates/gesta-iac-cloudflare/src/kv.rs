//! Workers KV namespaces.

use gesta_iac::{
    Cx, Diff, DiscoveryScope, Evidence, Listed, Nuking, Observed, Owner, Prior, Provider,
    ProviderError, Resource,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::api::{Api, ApiError, Request};

/// The longest title Cloudflare takes.
pub const MAX_NAMESPACE_TITLE: usize = 512;
/// The longest title gesta derives.
pub const MAX_DERIVED_TITLE: usize = 63;

/// Workers KV: "a namespace with this title already exists".
const TITLE_IN_USE: u32 = 10014;
/// Workers KV: "namespace not found".
const NAMESPACE_NOT_FOUND: u32 = 10013;

/// A Workers KV namespace. Its title is derived (with an instance suffix) unless fixed with
/// [`KvNamespace::named`]; titles are unique per account.
///
/// A new title renames the namespace in place: its id and its keys stay, and so does every
/// Worker that binds it ([`WorkerScript::kv`](crate::WorkerScript::kv) names the id). Deleting
/// the namespace deletes its keys.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvNamespace {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

impl KvNamespace {
    /// A namespace under a derived title.
    pub fn new() -> Self {
        Self::default()
    }

    /// A namespace under a fixed title, at most [`MAX_NAMESPACE_TITLE`] characters.
    pub fn named(title: impl Into<String>) -> Self {
        Self { title: Some(title.into()) }
    }
}

/// A KV namespace as the account reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvNamespaceAttrs {
    /// What Worker bindings name. A rename keeps it.
    pub id: String,
    pub title: String,
}

impl Resource for KvNamespace {
    const TYPE: &'static str = "Cloudflare.KvNamespace";
    type Attrs = KvNamespaceAttrs;
}

/// Creates, renames and deletes [`KvNamespace`]s.
#[derive(Clone, Debug)]
pub struct KvNamespaces {
    pub api: Api,
}

/// The namespace a get, list or create answer describes.
fn attrs_of(json: &Json) -> Option<KvNamespaceAttrs> {
    let text = |key: &str| json.get(key).and_then(Json::as_str).filter(|s| !s.is_empty());
    Some(KvNamespaceAttrs { id: text("id")?.to_owned(), title: text("title")?.to_owned() })
}

fn gone(error: &ApiError) -> bool {
    error.is_not_found() || error.has_code(NAMESPACE_NOT_FOUND)
}

/// Why Cloudflare would refuse `title`, checked before any request.
fn check_title(title: &str) -> Result<(), ProviderError> {
    let length = title.chars().count();
    if length == 0 {
        return Err(ProviderError::new("a KV namespace's title cannot be empty"));
    }
    if length > MAX_NAMESPACE_TITLE {
        return Err(ProviderError::new(format!(
            "a KV namespace's title is at most {MAX_NAMESPACE_TITLE} characters; this one has \
             {length}"
        )));
    }
    Ok(())
}

/// The title `props` gives, or the one derived for this copy.
fn title_of(cx: &Cx, props: &KvNamespace) -> String {
    props.title.clone().unwrap_or_else(|| cx.physical_name(MAX_DERIVED_TITLE))
}

impl KvNamespaces {
    async fn by_id(&self, id: &str) -> Result<Option<KvNamespaceAttrs>, ApiError> {
        match self.api.call(&Request::get(format!("/storage/kv/namespaces/{id}"))).await {
            Ok(found) => Ok(attrs_of(&found)),
            Err(e) if gone(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The listing takes no filter by title: every page is read.
    async fn by_title(&self, title: &str) -> Result<Option<KvNamespaceAttrs>, ApiError> {
        let found = self.api.list(&Request::get("/storage/kv/namespaces")).await?;
        Ok(found.iter().filter_map(attrs_of).find(|n| n.title == title))
    }

    /// The namespace by its recorded id, else by its title, and whose it is.
    async fn observe(
        &self,
        cx: &Cx,
        props: &KvNamespace,
        attrs: Option<&KvNamespaceAttrs>,
    ) -> Result<Observed<KvNamespaceAttrs>, ApiError> {
        let derived = props.title.is_none();
        if attrs.is_none() && derived && cx.fresh() {
            return Ok(Observed::Gone);
        }
        if let Some(attrs) = attrs
            && let Some(found) = self.by_id(&attrs.id).await?
        {
            return Ok(Observed::Found { attrs: found, owner: Owner::Ours });
        }
        // KV keeps no marker: a title derived from the instance id is this copy's, and a fixed
        // one with no record could be anyone's.
        let owner = if derived { Owner::Ours } else { Owner::Unmarked };
        Ok(match self.by_title(&title_of(cx, props)).await? {
            Some(attrs) => Observed::Found { attrs, owner },
            None => Observed::Gone,
        })
    }

    /// Create the namespace `title`. A create that fails may have succeeded (its answer lost),
    /// or met a namespace someone else just made: either way the listing says which is there.
    async fn create(
        &self,
        cx: &Cx,
        news: &KvNamespace,
        title: &str,
        what: &str,
    ) -> Result<KvNamespaceAttrs, ProviderError> {
        let request = Request::post("/storage/kv/namespaces", json!({ "title": title }));
        let error = match self.api.call(&request).await {
            Ok(created) => {
                return attrs_of(&created)
                    .ok_or_else(|| ProviderError::new(format!("creating {what}: no id")));
            }
            Err(error) => error,
        };
        if !error.has_code(TITLE_IN_USE) && !error.may_have_taken_effect() {
            return Err(error.into());
        }
        let Some(found) = self.by_title(title).await? else { return Err(error.into()) };
        let owner = if error.may_have_taken_effect() || news.title.is_none() {
            Owner::Ours
        } else {
            Owner::Unmarked
        };
        cx.claim(what, &owner)?;
        Ok(found)
    }

    /// Give namespace `id` the title `title`. Its id and keys stay.
    async fn rename(&self, id: &str, title: &str) -> Result<KvNamespaceAttrs, ProviderError> {
        let request =
            Request::put(format!("/storage/kv/namespaces/{id}"), json!({ "title": title }));
        let error = match self.api.call(&request).await {
            Ok(_) => return Ok(KvNamespaceAttrs { id: id.to_owned(), title: title.to_owned() }),
            Err(error) => error,
        };
        // An earlier attempt may have renamed it after all (its answer was lost).
        match self.by_id(id).await? {
            Some(found) if found.title == title => Ok(found),
            _ if error.has_code(TITLE_IN_USE) => Err(ProviderError::new(format!(
                "another KV namespace already has the title {title}; titles are unique in an \
                 account"
            ))),
            _ => Err(error.into()),
        }
    }
}

impl Provider<KvNamespace> for KvNamespaces {
    const STABLE_ATTRS: &'static [&'static str] = &["id"];

    /// A namespace has no `name` for its line, so the note gives its title.
    async fn nuking(
        &self,
        _scope: &DiscoveryScope<'_>,
        props: KvNamespace,
        attrs: &KvNamespaceAttrs,
    ) -> Result<Nuking<KvNamespace>, ProviderError> {
        Ok(Nuking::delete(props).note(format!("titled {}, with its keys", attrs.title)))
    }

    /// Namespaces under a title of the stage's shape: KV keeps no marker.
    async fn list(
        &self,
        scope: &DiscoveryScope<'_>,
    ) -> Result<Vec<Listed<KvNamespace>>, ProviderError> {
        let found = self.api.list(&Request::get("/storage/kv/namespaces")).await?;
        Ok(found
            .iter()
            .filter_map(attrs_of)
            .filter(|n| scope.derived(&n.title))
            .map(|n| Listed::new(KvNamespace::named(&n.title), n, Evidence::Name))
            .collect())
    }

    /// A new title renames the namespace in place: nothing replaces one.
    fn diff(
        &self,
        news: &KvNamespace,
        olds: &KvNamespace,
        _attrs: Option<&KvNamespaceAttrs>,
    ) -> Diff {
        if news == olds { Diff::Noop } else { Diff::Update }
    }

    /// Found by its recorded id or by a title derived from its instance id, the namespace is
    /// this stage's. One under a fixed title carries no marker, so without a record it is
    /// [`Owner::Unmarked`].
    async fn read(
        &self,
        cx: &Cx,
        props: &KvNamespace,
        attrs: Option<&KvNamespaceAttrs>,
    ) -> Result<Observed<KvNamespaceAttrs>, ProviderError> {
        Ok(self.observe(cx, props, attrs).await?)
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &KvNamespace,
        prior: Option<Prior<'_, KvNamespace>>,
    ) -> Result<KvNamespaceAttrs, ProviderError> {
        let title = title_of(cx, news);
        check_title(&title)?;
        let what = format!("KV namespace {title}");
        match self.observe(cx, news, prior.as_ref().map(|p| p.attrs)).await? {
            Observed::Found { attrs, owner } => {
                cx.claim(&what, &owner)?;
                if attrs.title == title {
                    return Ok(attrs);
                }
                self.rename(&attrs.id, &title).await
            }
            Observed::Gone => self.create(cx, news, &title, &what).await,
        }
    }

    /// Deletes the namespace and every key in it.
    async fn delete(
        &self,
        cx: &Cx,
        props: &KvNamespace,
        attrs: Option<&KvNamespaceAttrs>,
    ) -> Result<(), ProviderError> {
        let id = match attrs {
            Some(attrs) => attrs.id.clone(),
            None => match self.by_title(&title_of(cx, props)).await? {
                Some(found) => found.id,
                None => return Ok(()),
            },
        };
        match self.api.call(&Request::delete(format!("/storage/kv/namespaces/{id}"))).await {
            Ok(_) => Ok(()),
            Err(e) if gone(&e) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_title_is_checked_before_any_request() {
        assert!(check_title("flags").is_ok());
        assert!(check_title(&"é".repeat(MAX_NAMESPACE_TITLE)).is_ok(), "characters, not bytes");
        assert!(check_title("").is_err());
        let error = check_title(&"x".repeat(MAX_NAMESPACE_TITLE + 1)).unwrap_err();
        assert!(error.to_string().contains("at most 512"), "{error}");
    }

    #[test]
    fn a_new_title_is_an_update_never_a_replace() {
        let provider = KvNamespaces { api: Api::new(crate::api::Http::new(None, None)) };
        let diff = |news: &KvNamespace, olds: &KvNamespace| provider.diff(news, olds, None);
        assert_eq!(diff(&KvNamespace::new(), &KvNamespace::new()), Diff::Noop);
        assert_eq!(diff(&KvNamespace::named("a"), &KvNamespace::named("b")), Diff::Update);
        assert_eq!(diff(&KvNamespace::named("a"), &KvNamespace::new()), Diff::Update);
        assert_eq!(diff(&KvNamespace::new(), &KvNamespace::named("a")), Diff::Update);
    }
}
