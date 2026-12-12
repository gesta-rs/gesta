//! R2 buckets.

use std::time::Duration;

use crucible_iac::{Cx, Diff, Prior, Provider, ProviderError, Resource};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::api::{Api, ApiError, Request, set};

/// The longest bucket name crucible derives (R2's limit).
pub const MAX_BUCKET_NAME: usize = 63;

/// Rounds of listing and deleting objects an emptying makes before giving up (a round deletes a
/// page of up to 1,000 objects).
const MAX_EMPTY_ROUNDS: usize = 100_000;

/// Times a `force_destroy` delete empties the bucket again when an object landed after emptying.
const REEMPTY: u32 = 5;

/// An R2 bucket. Its name is derived (with an instance suffix) unless fixed with
/// [`R2Bucket::named`]; names are unique per account.
///
/// R2 refuses to delete a bucket that holds objects, and so does deleting this resource unless
/// `force_destroy` is set, in which case its objects are deleted first. The flag acts at delete
/// time from the last deployed props, so deploy it before destroying. Buckets holding data worth
/// keeping should also be protected ([`crucible_iac::Stack::protect`]).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct R2Bucket {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Where R2 places the bucket (`wnam`, `enam`, `weur`, `eeur`, `apac`, `oc`); fixed when it
    /// is created, so changing it replaces the bucket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location_hint: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub force_destroy: bool,
}

impl R2Bucket {
    pub fn named(name: impl Into<String>) -> Self {
        Self { name: Some(name.into()), ..Self::default() }
    }

    #[must_use]
    pub fn location_hint(mut self, hint: impl Into<String>) -> Self {
        self.location_hint = Some(hint.into());
        self
    }

    /// Delete the bucket's objects with it, instead of refusing to delete a bucket with objects.
    #[must_use]
    pub fn force_destroy(mut self, force: bool) -> Self {
        self.force_destroy = force;
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct R2BucketAttrs {
    /// What Worker bindings name.
    pub name: String,
}

impl Resource for R2Bucket {
    const TYPE: &'static str = "Cloudflare.R2Bucket";
    type Attrs = R2BucketAttrs;
}

/// Creates and deletes [`R2Bucket`]s.
#[derive(Clone, Debug)]
pub struct R2Buckets {
    pub api: Api,
}

/// R2's "the specified bucket does not exist".
const NO_SUCH_BUCKET: u32 = 10006;
/// R2's "the bucket you tried to create already exists, and you own it".
const ALREADY_YOURS: u32 = 10004;
/// R2's "the bucket you tried to delete is not empty".
const NOT_EMPTY: u32 = 10008;

fn missing(e: &ApiError) -> bool {
    e.is_not_found() || e.has_code(NO_SUCH_BUCKET)
}

impl R2Buckets {
    async fn exists(&self, name: &str) -> Result<bool, ApiError> {
        match self.api.call(&Request::get(format!("/r2/buckets/{name}"))).await {
            Ok(_) => Ok(true),
            Err(e) if missing(&e) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Delete every object in the bucket: list a page, delete it, until a listing is empty.
    async fn empty(&self, name: &str) -> Result<(), ProviderError> {
        for _ in 0..MAX_EMPTY_ROUNDS {
            let listing =
                Request::get(format!("/r2/buckets/{name}/objects")).query("per_page", 1000);
            let page = match self.api.call(&listing).await {
                Ok(page) => page,
                Err(e) if missing(&e) => return Ok(()),
                Err(e) => return Err(e.into()),
            };
            let keys: Vec<&str> = page
                .as_array()
                .map(|objects| objects.iter().filter_map(|o| o.get("key")?.as_str()).collect())
                .unwrap_or_default();
            if keys.is_empty() {
                return Ok(());
            }
            let delete = Request::delete_json(format!("/r2/buckets/{name}/objects"), json!(keys));
            match self.api.call(&delete).await {
                Ok(_) => {}
                Err(e) if missing(&e) => return Ok(()),
                Err(e) => return Err(e.into()),
            }
        }
        Err(ProviderError::new(format!("bucket {name} still has objects after emptying it")))
    }
}

impl Provider<R2Bucket> for R2Buckets {
    const STABLE_ATTRS: &'static [&'static str] = &["name"];

    fn diff(&self, news: &R2Bucket, olds: &R2Bucket, _attrs: Option<&R2BucketAttrs>) -> Diff {
        if news.name != olds.name || news.location_hint != olds.location_hint {
            // A fixed name kept across the change cannot be held by two buckets at once.
            Diff::Replace { delete_first: news.name.is_some() && news.name == olds.name }
        } else {
            // Only `force_destroy` is left, which changes nothing in the account.
            Diff::of(news, olds)
        }
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &R2Bucket,
        _prior: Option<Prior<'_, R2Bucket>>,
    ) -> Result<R2BucketAttrs, ProviderError> {
        let name = news.name.clone().unwrap_or_else(|| cx.physical_name(MAX_BUCKET_NAME));
        if !self.exists(&name).await? {
            let mut body = json!({ "name": name });
            if let Some(hint) = &news.location_hint {
                set(&mut body, "locationHint", json!(hint));
            }
            match self.api.call(&Request::post("/r2/buckets", body)).await {
                Ok(_) => {}
                Err(e) if e.has_code(ALREADY_YOURS) => {}
                // An earlier attempt (or this one, its answer lost) may have created it after all.
                Err(e) => {
                    if !self.exists(&name).await? {
                        return Err(e.into());
                    }
                }
            }
        }
        Ok(R2BucketAttrs { name })
    }

    async fn delete(
        &self,
        cx: &Cx,
        props: &R2Bucket,
        attrs: Option<&R2BucketAttrs>,
    ) -> Result<(), ProviderError> {
        let name = attrs
            .map(|a| a.name.clone())
            .or_else(|| props.name.clone())
            .unwrap_or_else(|| cx.physical_name(MAX_BUCKET_NAME));
        let mut attempts = 0;
        loop {
            if props.force_destroy {
                self.empty(&name).await?;
            }
            match self.api.call(&Request::delete(format!("/r2/buckets/{name}"))).await {
                Ok(_) => return Ok(()),
                Err(e) if missing(&e) => return Ok(()),
                // A writer that outlived the emptying (a Durable Object's alarm finishing an
                // archive segment as its Worker goes) landed an object: empty it again.
                Err(e) if e.has_code(NOT_EMPTY) && props.force_destroy && attempts < REEMPTY => {
                    attempts += 1;
                    self.api.pause(Duration::from_secs(2)).await;
                }
                Err(e) if e.has_code(NOT_EMPTY) => {
                    return Err(ProviderError::new(format!(
                        "bucket {name} is not empty, and R2 keeps a bucket that holds objects; to \
                         delete its objects with it, set `force_destroy` and deploy before \
                         deleting it"
                    )));
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_location_or_name_is_a_new_bucket() {
        let provider = R2Buckets { api: Api::new(crate::api::Http::new(None, None)) };
        let derived = R2Bucket::default();
        let diff = |news: &R2Bucket, olds: &R2Bucket| provider.diff(news, olds, None);
        assert_eq!(diff(&derived.clone().force_destroy(true), &derived), Diff::Update);
        let moved = derived.clone().location_hint("weur");
        assert_eq!(diff(&moved, &derived), Diff::Replace { delete_first: false });
        let fixed = R2Bucket::named("archive");
        let fixed_moved = fixed.clone().location_hint("weur");
        assert_eq!(diff(&fixed_moved, &fixed), Diff::Replace { delete_first: true });
        assert_eq!(diff(&fixed, &derived), Diff::Replace { delete_first: false });
    }
}
