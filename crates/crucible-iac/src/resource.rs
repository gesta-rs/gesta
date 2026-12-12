//! Resources, providers, and the type-erased registry the engine drives them through.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::future::Future;
use std::marker::PhantomData;

use futures_util::future::LocalBoxFuture;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value as Json;

use crate::input::Unresolved;
use crate::names::physical_name;

/// A kind of infrastructure. The implementing type is the resource's *props*: what you declare.
/// [`Resource::Attrs`] is what the provider reports back once it exists (ids, URLs, ...), and
/// what other resources can reference with [`Handle::output`](crate::Handle::output).
pub trait Resource: Serialize + DeserializeOwned + Clone + Debug + 'static {
    /// Stable type name, stored in state and used to find the provider, e.g. `"Cloudflare.D1"`.
    const TYPE: &'static str;
    type Attrs: Serialize + DeserializeOwned + Clone + Debug + 'static;
}

/// What a change of props requires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Diff {
    Noop,
    Update,
    /// The resource must be recreated. By default the new copy is created first, dependents move
    /// to it, and the old copy is deleted at the end of the run. `delete_first` deletes the old
    /// copy before creating the new one, for resources that cannot coexist (a fixed name).
    Replace {
        delete_first: bool,
    },
}

impl Diff {
    /// The default diff: [`Diff::Update`] if the props serialize differently, else [`Diff::Noop`].
    pub fn of<R: Serialize>(news: &R, olds: &R) -> Self {
        match (serde_json::to_value(news), serde_json::to_value(olds)) {
            (Ok(news), Ok(olds)) if news == olds => Self::Noop,
            _ => Self::Update,
        }
    }
}

/// The props and attributes a resource was last applied with.
#[derive(Debug)]
pub struct Prior<'a, R: Resource> {
    pub props: &'a R,
    pub attrs: &'a R::Attrs,
}

/// What a provider call is about: which stack, stage and resource, and which copy of it.
#[derive(Clone, Debug)]
pub struct Cx {
    pub(crate) stack: String,
    pub(crate) stage: String,
    pub(crate) fqn: String,
    pub(crate) instance_id: String,
}

impl Cx {
    pub fn stack(&self) -> &str {
        &self.stack
    }

    pub fn stage(&self) -> &str {
        &self.stage
    }

    /// The resource's fully qualified name in the stack (its id, with any `/` namespaces).
    pub fn fqn(&self) -> &str {
        &self.fqn
    }

    /// Identifies this copy of the resource. Written to state *before* the provider is called and
    /// kept until the copy is deleted (a replace makes a new copy with a new id), so a retry after
    /// a crash sees the same id.
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// A deterministic cloud name for this copy, `{stack}-{stage}-{fqn}-{suffix}` lowercased and
    /// at most `max_len` characters. Derived from the instance id, so it survives a crash: use it
    /// to find a resource a crashed run may already have created, instead of creating another.
    pub fn physical_name(&self, max_len: usize) -> String {
        physical_name(&self.stack, &self.stage, &self.fqn, &self.instance_id, max_len)
    }
}

/// A provider call failed. The message is shown to the user and the run continues with whatever
/// does not depend on this resource.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct ProviderError {
    message: String,
}

impl ProviderError {
    pub fn new(message: impl Into<String>) -> Self {
        Self { message: message.into() }
    }
}

impl From<Unresolved> for ProviderError {
    fn from(unresolved: Unresolved) -> Self {
        Self::new(unresolved.to_string())
    }
}

/// Creates, updates and deletes one [`Resource`] type in some cloud.
///
/// `reconcile` and `delete` must be idempotent, because the engine retries them after a crash
/// without knowing whether the earlier attempt took effect:
/// - `reconcile` observes, then ensures, then syncs: find the resource (by `prior` attributes, or
///   by [`Cx::physical_name`] when there are none), create it if missing, and make it match `news`.
/// - `delete` treats "not found" as success, and must cope with `attrs: None` (a copy whose
///   creation crashed before its attributes were recorded) by looking it up by name.
pub trait Provider<R: Resource>: 'static {
    /// Attribute keys an update never changes (ids, names). While a resource is being updated, the
    /// plan resolves references to these from the current state, so dependents are planned
    /// precisely instead of against values known only after the apply.
    const STABLE_ATTRS: &'static [&'static str] = &[];

    /// What changing `olds` into `news` requires. `attrs` is `None` if the resource's creation
    /// was interrupted. Defaults to [`Diff::of`], which treats a value not known yet as a change.
    ///
    /// While planning, an [`Input`](crate::Input) field of `news` that references a resource
    /// changing in the same run may still be an [`Input::Ref`](crate::Input::Ref): its value is
    /// only known once that change is applied. The plan shows what this returns, and the apply,
    /// which calls it again with every value known, may do less but never more: anything more
    /// destructive is refused until the user plans again. So when a field that forces a replace is
    /// not known yet, return [`Diff::Replace`] if the plan should show the replace up front, or
    /// let the apply refuse it and the next plan show it.
    fn diff(&self, news: &R, olds: &R, attrs: Option<&R::Attrs>) -> Diff {
        let _ = attrs;
        Diff::of(news, olds)
    }

    /// Create the resource (`prior: None`) or update it, returning its attributes.
    fn reconcile(
        &self,
        cx: &Cx,
        news: &R,
        prior: Option<Prior<'_, R>>,
    ) -> impl Future<Output = Result<R::Attrs, ProviderError>>;

    /// Delete the resource; succeed if it is already gone.
    fn delete(
        &self,
        cx: &Cx,
        props: &R,
        attrs: Option<&R::Attrs>,
    ) -> impl Future<Output = Result<(), ProviderError>>;
}

/// A provider seen through JSON, so the engine can hold providers of every type in one map.
/// Errors are messages for the user.
pub(crate) trait Erased {
    fn stable_attrs(&self) -> &'static [&'static str];
    fn diff(&self, news: &Json, olds: &Json, attrs: Option<&Json>) -> Result<Diff, String>;
    fn reconcile<'a>(
        &'a self,
        cx: &'a Cx,
        news: &'a Json,
        prior: Option<(&'a Json, &'a Json)>,
    ) -> LocalBoxFuture<'a, Result<Json, String>>;
    fn delete<'a>(
        &'a self,
        cx: &'a Cx,
        props: &'a Json,
        attrs: Option<&'a Json>,
    ) -> LocalBoxFuture<'a, Result<(), String>>;
}

struct Typed<R, P> {
    provider: P,
    _resource: PhantomData<fn() -> R>,
}

fn decode<T: DeserializeOwned>(json: &Json, what: &str) -> Result<T, String> {
    serde_json::from_value(json.clone()).map_err(|e| format!("cannot decode {what}: {e}"))
}

impl<R: Resource, P: Provider<R>> Erased for Typed<R, P> {
    fn stable_attrs(&self) -> &'static [&'static str] {
        P::STABLE_ATTRS
    }

    fn diff(&self, news: &Json, olds: &Json, attrs: Option<&Json>) -> Result<Diff, String> {
        let news: R = decode(news, "props")?;
        let olds: R = decode(olds, "stored props")?;
        let attrs: Option<R::Attrs> = attrs.map(|a| decode(a, "stored attributes")).transpose()?;
        Ok(self.provider.diff(&news, &olds, attrs.as_ref()))
    }

    fn reconcile<'a>(
        &'a self,
        cx: &'a Cx,
        news: &'a Json,
        prior: Option<(&'a Json, &'a Json)>,
    ) -> LocalBoxFuture<'a, Result<Json, String>> {
        Box::pin(async move {
            let news: R = decode(news, "props")?;
            let prior: Option<(R, R::Attrs)> = match prior {
                Some((props, attrs)) => {
                    Some((decode(props, "stored props")?, decode(attrs, "stored attributes")?))
                }
                None => None,
            };
            let prior = prior.as_ref().map(|(props, attrs)| Prior { props, attrs });
            let attrs =
                self.provider.reconcile(cx, &news, prior).await.map_err(|e| e.to_string())?;
            serde_json::to_value(attrs).map_err(|e| format!("cannot encode attributes: {e}"))
        })
    }

    fn delete<'a>(
        &'a self,
        cx: &'a Cx,
        props: &'a Json,
        attrs: Option<&'a Json>,
    ) -> LocalBoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let props: R = decode(props, "stored props")?;
            let attrs: Option<R::Attrs> =
                attrs.map(|a| decode(a, "stored attributes")).transpose()?;
            self.provider.delete(cx, &props, attrs.as_ref()).await.map_err(|e| e.to_string())
        })
    }
}

/// The providers a run can use, keyed by [`Resource::TYPE`]. Destroy and orphan deletes find
/// providers from the type stored in state, so a provider must stay registered for as long as
/// any resource of its type may exist.
///
/// The engine's own resource types are registered from the start:
/// [`GeneratedSecret`](crate::GeneratedSecret).
pub struct Providers {
    by_type: BTreeMap<&'static str, Box<dyn Erased>>,
    duplicates: Vec<&'static str>,
}

impl Default for Providers {
    fn default() -> Self {
        let none = Self { by_type: BTreeMap::new(), duplicates: Vec::new() };
        none.with::<crate::GeneratedSecret>(crate::generated::Generator)
    }
}

impl Providers {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register the provider for `R`. Registering a type twice is reported when planning.
    pub fn with<R: Resource>(mut self, provider: impl Provider<R>) -> Self {
        let erased = Typed { provider, _resource: PhantomData };
        if self.by_type.insert(R::TYPE, Box::new(erased)).is_some() {
            self.duplicates.push(R::TYPE);
        }
        self
    }

    pub(crate) fn get(&self, resource_type: &str) -> Option<&dyn Erased> {
        self.by_type.get(resource_type).map(|p| &**p)
    }

    pub(crate) fn duplicates(&self) -> &[&'static str] {
        &self.duplicates
    }
}
