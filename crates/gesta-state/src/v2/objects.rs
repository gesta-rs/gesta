//! Stage-local immutable admissions. Callers supply the enclosing transaction and check
//! authority and reachability. Knowing an id is never permission to read or publish it.

mod metadata;
mod paths;
pub(crate) mod retention;
mod storage;

use crate::MAX_VALUE_BYTES;
use crate::sql::{Sql, SqlError};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::Value as Json;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

const PAGE_BYTES: usize = 65_536;
const HEAD_BYTES: usize = 4096;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("invalid_object")]
    Invalid,
    #[error("object_too_large")]
    TooLarge,
    #[error("immutable_conflict")]
    Conflict,
    #[error("missing_object")]
    Missing,
    #[error(transparent)]
    Sql(#[from] SqlError),
}

type Result<T, E = Error> = std::result::Result<T, E>;

fn require(valid: bool) -> Result<()> {
    valid.then_some(()).ok_or(Error::Invalid)
}

fn hex(text: &str, size: usize) -> Result<&str> {
    require(text.len() == size && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))?;
    Ok(text)
}

/// The id covers stored bytes, without transport encoding or a trailing newline.
pub fn digest(bytes: &[u8]) -> String {
    let mut id = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        let _ = write!(id, "{byte:02x}");
    }
    id
}

fn version(kind: &str) -> bool {
    matches!(kind, "resource" | "evidence" | "approved_intent" | "journal")
}

fn limit(kind: &str) -> Result<usize> {
    match kind {
        "head" => Ok(HEAD_BYTES),
        "resources" | "ownership" | "availability" | "evidence_index" | "affected" | "plan"
        | "owner_delta" | "inventory" => Ok(PAGE_BYTES),
        _ if version(kind) => Ok(MAX_VALUE_BYTES),
        _ => Err(Error::Invalid),
    }
}

/// A stage namespace in the current SQLite transaction. Errors from SQL require rollback.
pub struct Objects<'a, S> {
    sql: &'a S,
    stage: &'a str,
}

impl<'a, S: Sql> Objects<'a, S> {
    /// Open the object tables without seeding any admissions.
    pub fn open(sql: &'a S, stage: &'a str) -> Result<Self> {
        hex(stage, 32)?;
        retention::schema(sql)?;
        Ok(Self { sql, stage })
    }

    /// Admit the content of a staging request after the caller has checked its live grant
    /// and operation. Journal records are written only by the journal CAS, never staging.
    pub fn stage(&self, body: &Json) -> Result<()> {
        self.stage_with(body, |_| Ok(()))
    }

    /// Pass the verified length to the operation's debit check, including for existing
    /// content. The caller deduplicates charges by operation receipt. Refusal writes no
    /// object. Roll back the debit with this transaction on any later SQL error.
    pub fn stage_with<E: From<Error>>(
        &self,
        body: &Json,
        debit: impl FnOnce(usize) -> Result<(), E>,
    ) -> Result<(), E> {
        use metadata::{field, fields, text};
        let kind = text(body, "kind")?;
        let id = hex(text(body, "id")?, 64)?;
        hex(text(body, "operation")?, 32)?;
        require(kind != "journal" && text(field(body, "grant")?, "stage")? == self.stage)?;
        let max = limit(kind)?;
        let content = if version(kind) { "bytes" } else { "object" };
        fields(body, &["grant", "operation", "kind", "id", content])?;
        if version(kind) {
            let encoded = text(body, content)?;
            if encoded.len() > (max * 8).div_ceil(6) {
                return Err(Error::TooLarge.into());
            }
            let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| Error::Invalid)?;
            self.admit(kind, id, bytes, None, debit)
        } else {
            let object = field(body, content)?;
            let bytes = metadata::canonical(object, max)?;
            self.admit(kind, id, bytes, Some(object), debit)
        }
    }

    /// Admit exact canonical metadata bytes or an opaque version under its semantic role.
    /// The engine, not the store, authenticates the contents of private frames.
    pub fn put(&self, kind: &str, id: &str, bytes: Vec<u8>) -> Result<()> {
        hex(id, 64)?;
        let max = limit(kind)?;
        if bytes.len() > max {
            return Err(Error::TooLarge);
        }
        self.admit(kind, id, bytes, None, |_| Ok(()))
    }

    fn admit<E: From<Error>>(
        &self,
        kind: &str,
        id: &str,
        bytes: Vec<u8>,
        object: Option<&Json>,
        debit: impl FnOnce(usize) -> Result<(), E>,
    ) -> Result<(), E> {
        require(!bytes.is_empty())?;
        if digest(&bytes) != id {
            return Err(Error::Conflict.into());
        }
        if let Some(existing) = self.lookup(kind, id)? {
            if existing.length != bytes.len() || self.read(kind, id, existing.length)? != bytes {
                return Err(Error::Conflict.into());
            }
            return debit(existing.length);
        }
        let decoded;
        let (summary, projection) = if version(kind) {
            (storage::Summary::default(), None)
        } else {
            let object = match object {
                Some(object) => object,
                None => {
                    decoded = serde_json::from_slice(&bytes).map_err(|_| Error::Invalid)?;
                    require(metadata::canonical(&decoded, limit(kind)?)? == bytes)?;
                    &decoded
                }
            };
            (self.validate(kind, object)?, Some(object))
        };
        debit(bytes.len())?;
        if let Some(node) = projection {
            self.project(kind, id, node)?;
        }
        self.insert(kind, id, bytes, summary)?;
        self.link(kind, id, projection).map_err(Error::Sql)?;
        Ok(())
    }

    /// Return the verified admission length without fetching the payload.
    pub fn length(&self, kind: &str, id: &str) -> Result<usize> {
        Ok(self.required(kind, id)?.length)
    }

    /// Read exact stored bytes, checking the original length and SHA-256 on every read.
    pub fn get(&self, kind: &str, id: &str) -> Result<Vec<u8>> {
        let length = self.length(kind, id)?;
        self.read(kind, id, length)
    }
}
