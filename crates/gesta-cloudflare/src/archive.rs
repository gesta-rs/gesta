//! The history archive on R2 ([`gesta_core::ModelBuilder::archive`]).

use std::{pin::pin, time::Duration};

use futures_util::future::{Either, select};
use gesta_host::{Archive, ArchiveError};
use worker::{Bucket, Delay, Env};

/// A model's archive bucket, with a timeout on every call (an alarm must never hang).
pub(crate) struct R2Archive {
    bucket: Bucket,
    binding: String,
    timeout: Duration,
}

impl R2Archive {
    pub(crate) fn new(env: &Env, binding: &str, timeout: Duration) -> Result<Self, ArchiveError> {
        let bucket =
            env.bucket(binding).map_err(|e| ArchiveError(format!("binding {binding}: {e}")))?;
        Ok(Self { bucket, binding: binding.to_string(), timeout })
    }

    async fn within<T>(
        &self,
        what: String,
        work: impl Future<Output = worker::Result<T>>,
    ) -> Result<T, ArchiveError> {
        match select(pin!(work), pin!(Delay::from(self.timeout))).await {
            Either::Left((Ok(value), _)) => Ok(value),
            Either::Left((Err(error), _)) => Err(ArchiveError(format!("{what}: {error}"))),
            Either::Right(_) => {
                Err(ArchiveError(format!("{what}: no answer within {:?}", self.timeout)))
            }
        }
    }
}

impl Archive for R2Archive {
    /// R2 checks the bytes against `sha256` and refuses the write if they differ. Writing a key
    /// again replaces it: segments are deterministic, so a retry writes the same bytes.
    async fn put(&self, key: &str, bytes: Vec<u8>, sha256: [u8; 32]) -> Result<(), ArchiveError> {
        let what = format!("{} put {key}", self.binding);
        let put = self.bucket.put(key, bytes).sha256(sha256.to_vec()).execute();
        self.within(what, put).await.map(|_| ())
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ArchiveError> {
        let what = format!("{} get {key}", self.binding);
        let read = async {
            let Some(object) = self.bucket.get(key).execute().await? else {
                return Ok(None);
            };
            match object.body() {
                Some(body) => body.bytes().await.map(Some),
                None => Err(worker::Error::RustError("the object has no body".into())),
            }
        };
        self.within(what, read).await
    }

    /// R2 answers a delete of a key that is not there as it answers any other delete.
    async fn delete(&self, key: &str) -> Result<(), ArchiveError> {
        let what = format!("{} delete {key}", self.binding);
        self.within(what, self.bucket.delete(key)).await
    }
}
