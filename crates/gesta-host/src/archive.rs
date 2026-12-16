//! Old history leaves an object as sealed segments in an archive (R2 on Cloudflare), and is read
//! back from there, so an object's history is not bounded by its storage.
//!
//! An object seals its oldest log rows (an aggregate's events, a view's inbox) into a segment:
//! a header line, then one JSON line per row exactly as stored. The bytes depend only on the
//! rows, so a segment rebuilt after a crash is identical, and writing it again is harmless.
//! Archiving takes three steps, each safe to repeat ([`crate::Object::plan_archive`]):
//!
//! 1. a transaction records the segment as pending (its range, key and checksum);
//! 2. the segment is written to the archive, with its checksum;
//! 3. a transaction marks it sealed and deletes its rows, only once the write has succeeded.
//!
//! Reads go through the archive for sealed ranges and verify the checksum. A segment that is
//! missing or does not match is an error that is retried, never skipped.

use std::future::Future;

use gesta_core::{EventMeta, StoredEvent, StreamId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{HostError, Row, SqlValue, object::Cols};

/// Where sealed segments go. Async, and only ever called between an object's transactions.
pub trait Archive {
    /// Store `bytes` at `key`; the archive should refuse them if they do not hash to `sha256`.
    /// Writing the same bytes to the same key again must succeed (a retry after a lost answer).
    fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        sha256: [u8; 32],
    ) -> impl Future<Output = Result<(), ArchiveError>>;

    /// The bytes at `key`, or `None` if there are none.
    fn get(&self, key: &str) -> impl Future<Output = Result<Option<Vec<u8>>, ArchiveError>>;
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("archive: {0}")]
pub struct ArchiveError(pub String);

/// Which log of an object a segment holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Log {
    /// An aggregate's events, by `seq`.
    Events,
    /// A view's inbox, by `id` (the view's version after applying the row).
    Inbox,
}

impl Log {
    pub fn as_str(self) -> &'static str {
        match self {
            Log::Events => "events",
            Log::Inbox => "inbox",
        }
    }

    pub(crate) fn parse(text: &str) -> Option<Self> {
        match text {
            "events" => Some(Log::Events),
            "inbox" => Some(Log::Inbox),
            _ => None,
        }
    }

    pub(crate) fn table(self) -> &'static str {
        match self {
            Log::Events => "gesta_events",
            Log::Inbox => "gesta_inbox",
        }
    }

    /// The column rows are ordered and addressed by.
    pub(crate) fn position(self) -> &'static str {
        match self {
            Log::Events => "seq",
            Log::Inbox => "id",
        }
    }

    /// The rows as stored, in segment column order.
    pub(crate) fn columns(self) -> &'static str {
        match self {
            Log::Events => "seq, kind, rev, payload, command_id, correlation_id, at, hlc, decision",
            Log::Inbox => "id, source, seq, event",
        }
    }

    /// How many of [`Log::columns`] every segment row holds: a later column (`decision`) is
    /// left out of a row where it is `NULL`, so a row encodes as it did before the column.
    fn base_columns(self) -> usize {
        match self {
            Log::Events => 8,
            Log::Inbox => 4,
        }
    }

    /// The column holding most of a row's bytes (for sizing segments).
    pub(crate) fn body(self) -> &'static str {
        match self {
            Log::Events => "payload",
            Log::Inbox => "event",
        }
    }
}

/// One entry of an object's history: its position in the log, the stream the event came from
/// (the aggregate itself, or a view's source) and the event as stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub position: u64,
    pub source: StreamId,
    pub event: StoredEvent,
}

/// A sealed (or pending) segment of a log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentRef {
    pub log: Log,
    pub first: u64,
    pub last: u64,
    pub count: u64,
    pub key: String,
    /// Lowercase hex.
    pub sha256: String,
    pub bytes: u64,
}

/// The first line of every segment: what it holds, so it cannot be read for the wrong object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Header {
    gesta: String,
    object: String,
    log: Log,
    first: u64,
    last: u64,
    count: u64,
}

const FORMAT: &str = "segment-v1";

/// The archive key of a segment: `{model}/{hash of the object's name}/{log}-{first}-{last}.jsonl`,
/// positions zero-padded so keys sort in log order.
pub fn segment_key(model: &str, object: &str, log: Log, first: u64, last: u64) -> String {
    let mut hash = sha256_hex(object.as_bytes());
    hash.truncate(32);
    format!("{model}/{hash}/{}-{first:020}-{last:020}.jsonl", log.as_str())
}

pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex(&sha256(bytes))
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// A segment of `rows` (as selected by [`Log::columns`], in order): deterministic bytes.
pub(crate) fn encode(object: &str, log: Log, rows: &[Row]) -> Result<Vec<u8>, HostError> {
    let position = |row: Option<&Row>| -> Result<u64, HostError> {
        let row = row.ok_or_else(|| HostError::corrupt("empty segment"))?;
        Cols::new(row, "segment row").u64(0)
    };
    let header = Header {
        gesta: FORMAT.into(),
        object: object.into(),
        log,
        first: position(rows.first())?,
        last: position(rows.last())?,
        count: rows.len() as u64,
    };
    let mut out = serde_json::to_vec(&header).map_err(HostError::corrupt)?;
    for row in rows {
        out.push(b'\n');
        let mut values: Vec<serde_json::Value> = row
            .iter()
            .map(|value| match value {
                SqlValue::Integer(n) => Ok((*n).into()),
                SqlValue::Text(text) => Ok(text.as_str().into()),
                SqlValue::Null => Ok(serde_json::Value::Null),
                other => Err(HostError::corrupt(format!("unexpected log value {other:?}"))),
            })
            .collect::<Result<_, _>>()?;
        while values.len() > log.base_columns() && values.last() == Some(&serde_json::Value::Null) {
            values.pop();
        }
        serde_json::to_writer(&mut out, &values).map_err(HostError::corrupt)?;
    }
    out.push(b'\n');
    Ok(out)
}

/// Read a segment written by [`encode`] for `object`, checking it is the one `segment` names.
/// `own` is the stream of an aggregate's own events (ignored for inboxes).
pub(crate) fn decode(
    object: &str,
    own: Option<&StreamId>,
    segment: &SegmentRef,
    bytes: &[u8],
) -> Result<Vec<HistoryEntry>, HostError> {
    let bad = |problem: String| HostError::Archive(format!("segment {}: {problem}", segment.key));
    if sha256_hex(bytes) != segment.sha256 {
        return Err(bad("checksum does not match".into()));
    }
    let mut lines = bytes.split(|b| *b == b'\n').filter(|line| !line.is_empty());
    let header: Header = serde_json::from_slice(lines.next().unwrap_or_default())
        .map_err(|e| bad(format!("header: {e}")))?;
    let expected = Header {
        gesta: FORMAT.into(),
        object: object.into(),
        log: segment.log,
        first: segment.first,
        last: segment.last,
        count: segment.count,
    };
    if header != expected {
        return Err(bad(format!("holds {header:?}, expected {expected:?}")));
    }
    let mut entries = Vec::with_capacity(usize::try_from(segment.count).unwrap_or(0));
    for line in lines {
        let entry = match segment.log {
            Log::Events => {
                let mut values: Vec<serde_json::Value> =
                    serde_json::from_slice(line).map_err(|e| bad(format!("row: {e}")))?;
                let decision = match values.len() {
                    8 => None,
                    9 => match values.pop() {
                        Some(serde_json::Value::String(tag)) => Some(
                            serde_json::from_str(&tag)
                                .map_err(|e| bad(format!("decision: {e}")))?,
                        ),
                        _ => None,
                    },
                    n => return Err(bad(format!("a row of {n} columns"))),
                };
                let (seq, kind, rev, payload, command_id, correlation_id, at, hlc): (
                    u64,
                    String,
                    u32,
                    String,
                    String,
                    String,
                    u64,
                    u64,
                ) = serde_json::from_value(serde_json::Value::Array(values))
                    .map_err(|e| bad(format!("row: {e}")))?;
                let source = own.cloned().ok_or_else(|| bad("events of no stream".into()))?;
                let payload =
                    serde_json::from_str(&payload).map_err(|e| bad(format!("payload: {e}")))?;
                let meta = EventMeta { command_id, correlation_id, at, hlc, decision };
                HistoryEntry {
                    position: seq,
                    source,
                    event: StoredEvent { seq, kind, rev, payload, meta },
                }
            }
            Log::Inbox => {
                let (id, source, _seq, event): (u64, String, u64, String) =
                    serde_json::from_slice(line).map_err(|e| bad(format!("row: {e}")))?;
                let source = StreamId::parse(&source).ok_or_else(|| bad("inbox source".into()))?;
                let event = serde_json::from_str(&event).map_err(|e| bad(format!("event: {e}")))?;
                HistoryEntry { position: id, source, event }
            }
        };
        entries.push(entry);
    }
    let positions: Vec<u64> = entries.iter().map(|e| e.position).collect();
    let contiguous = positions.iter().copied().eq(segment.first..=segment.last);
    if !contiguous || entries.len() as u64 != segment.count {
        return Err(bad("rows are not the range it names".into()));
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_sort_in_log_order_and_hide_object_names() {
        let a = segment_key("Bank", "Bank.agg:Account/a-1", Log::Events, 1, 9);
        let b = segment_key("Bank", "Bank.agg:Account/a-1", Log::Events, 10, 100);
        assert!(a < b, "{a} {b}");
        assert!(a.starts_with("Bank/") && !a.contains("Account"), "{a}");
        assert!(a.ends_with("/events-00000000000000000001-00000000000000000009.jsonl"), "{a}");
    }

    #[test]
    fn segments_round_trip_and_refuse_tampering() {
        let row = |seq: i64, payload: &str| -> Row {
            vec![
                SqlValue::Integer(seq),
                "Opened".into(),
                SqlValue::Integer(1),
                payload.into(),
                "c".into(),
                "corr".into(),
                SqlValue::Integer(5),
                SqlValue::Integer(0),
            ]
        };
        let rows = [row(1, r#"{"type":"Opened","n":1}"#), row(2, r#"{"type":"Opened","n":2}"#)];
        let object = "Bank.agg:Account/a-1";
        let bytes = encode(object, Log::Events, &rows).unwrap();
        assert_eq!(bytes, encode(object, Log::Events, &rows).unwrap(), "deterministic");
        let segment = SegmentRef {
            log: Log::Events,
            first: 1,
            last: 2,
            count: 2,
            key: "k".into(),
            sha256: sha256_hex(&bytes),
            bytes: bytes.len() as u64,
        };
        let own = StreamId::new("Account", "a-1");
        let entries = decode(object, Some(&own), &segment, &bytes).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].event.payload["n"], 2);
        assert_eq!(entries[1].source, own);

        let mut tampered = bytes.clone();
        let digit = tampered.iter().rposition(u8::is_ascii_digit).unwrap();
        tampered[digit] = if tampered[digit] == b'9' { b'8' } else { tampered[digit] + 1 };
        let error = decode(object, Some(&own), &segment, &tampered).unwrap_err();
        assert!(error.to_string().contains("checksum"), "{error}");
        // Another object's segment, even with the right checksum.
        let error = decode("Bank.agg:Account/a-2", Some(&own), &segment, &bytes).unwrap_err();
        assert!(error.to_string().contains("expected"), "{error}");
    }
}
