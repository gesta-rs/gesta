//! The JSON bodies of the store's requests and answers.

use serde::{Deserialize, Serialize};

/// `GET /v1/version`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Version {
    pub protocol: u32,
}

/// `POST …/lease`: take the stage's lease for `ttl_ms`. A take with the live lease's `nonce`
/// returns that lease.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TakeLease {
    pub holder: String,
    pub nonce: String,
    pub ttl_ms: u64,
}

/// A lease taken or renewed: its fencing token, and when it expires on the store's clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub token: u64,
    pub expires_at: u64,
}

/// `DELETE …/lease`: the holder whose lease was broken, if there was one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Broken {
    pub holder: Option<String>,
}

/// One stored row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredRow {
    pub fqn: String,
    #[serde(with = "base64_bytes")]
    pub bytes: Vec<u8>,
}

/// `GET …/rows`: rows in fqn order, and the fqn to ask `after` for the next page.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowsPage {
    pub rows: Vec<StoredRow>,
    pub next: Option<String>,
}

/// `GET …/summary`: the stage at a glance, for `state list`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Summary {
    pub rows: u64,
    /// The live lease's holder; an expired lease is not reported.
    pub holder: Option<String>,
    pub expires_at: Option<u64>,
    pub moved: Option<String>,
}

/// One entry of a stage's version log: a write, as it was applied.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    /// Per stage, only grows, never reused.
    pub seq: u64,
    /// When the store applied it, in ms on its clock.
    pub at: u64,
    /// The holder of the lease it was written under.
    pub holder: String,
    /// `put`, `delete`, `outputs`, `delete_outputs`, `moved`, `keyring` or `migrated`.
    pub op: String,
    /// The fqn written; `.outputs`, `.keyring` or `.moved` for the stage's other records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fqn: Option<String>,
    /// The bytes written; none for a delete. A keyring entry holds only metadata.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "base64_option")]
    pub bytes: Option<Vec<u8>>,
}

/// A keyring entry's bytes: the active data key and the ids of its wrappers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyringSummary {
    pub active: String,
    pub wrappers: Vec<String>,
}

/// `GET …/history?before=SEQ&limit=N`: entries newest first, and the `before` of the next page.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryPage {
    pub entries: Vec<LogEntry>,
    pub next: Option<u64>,
    /// The oldest seq the stage can be rebuilt at; none when no entry is inside the window.
    pub restorable_from: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageName {
    pub stack: String,
    pub stage: String,
}

/// `GET /v1/stages[?after=STACK/STAGE&limit=N]`: stages that have taken a lease, in name order,
/// a page at a time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stages {
    pub stages: Vec<StageName>,
    /// The `after` of the next page, when more stages follow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

/// The body of every refusal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    /// `bad_request`, `unauthorized`, `not_found`, `lease_held`, `lease_lost`, `too_large`,
    /// `protocol` or `internal`.
    pub error: String,
    pub message: String,
    /// `lease_held` and `lease_lost`: who holds (or last took) the lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<String>,
    /// `lease_held`: when the live lease expires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
    /// `protocol`: the protocol the store speaks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<u32>,
}

impl ErrorBody {
    pub fn new(error: &str, message: impl Into<String>) -> Self {
        Self {
            error: error.to_owned(),
            message: message.into(),
            holder: None,
            expires_at: None,
            protocol: None,
        }
    }
}

mod base64_bytes {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(deserializer)?;
        STANDARD.decode(text).map_err(serde::de::Error::custom)
    }
}

mod base64_option {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use serde::{Deserialize, Deserializer, Serializer};

    #[allow(clippy::ref_option)]
    pub fn serialize<S: Serializer>(
        bytes: &Option<Vec<u8>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match bytes {
            Some(bytes) => serializer.serialize_str(&STANDARD.encode(bytes)),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Vec<u8>>, D::Error> {
        let text = Option::<String>::deserialize(deserializer)?;
        text.map(|text| STANDARD.decode(text).map_err(serde::de::Error::custom)).transpose()
    }
}
