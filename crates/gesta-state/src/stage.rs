//! One stage's object, `{stack}/{stage}`: its lease, its rows, its keyring and its version log.
//!
//! Every write is checked against the lease before anything is written, so a refusal writes
//! nothing; a SQL failure returns `Err`, and the platform rolls the request back. Every write
//! appends a log entry in the same transaction.

use serde::de::DeserializeOwned;

use crate::MAX_VALUE_BYTES;
use crate::front::{Target, not_found, split};
use crate::http::{LEASE_HEADER, Method, REQUEST_HEADER, Request, Response};
use crate::names::{decode_segment, valid_fqn};
use crate::sql::{Row, Sql, SqlError, Value};
use crate::wire::{
    Broken, ErrorBody, HistoryPage, KeyringSummary, Lease, LogEntry, RowsPage, StoredRow, Summary,
    TakeLease,
};

/// The object's schema. A stage written by a newer store is refused, never misread.
pub const SCHEMA: u32 = 1;
/// The shortest lease a run may take.
pub const MIN_TTL_MS: u64 = 1_000;
/// The longest lease a run may take.
pub const MAX_TTL_MS: u64 = 600_000;
/// The most rows `GET …/rows` returns at once.
pub const PAGE_ROWS: usize = 256;
/// The most row bytes one page holds (a page holds at least one row).
pub const PAGE_BYTES: usize = 4 * 1024 * 1024;
/// The longest lease holder.
pub const MAX_HOLDER_LEN: usize = 256;
/// The longest nonce or request id.
pub const MAX_ID_LEN: usize = 128;
/// How long the version log keeps entries unless the store is told otherwise.
pub const DEFAULT_HISTORY_DAYS: u32 = 30;
/// The shortest and longest `history_days` a store accepts.
pub const HISTORY_DAYS: std::ops::RangeInclusive<u32> = 1..=3_650;
/// The most log entries one write prunes.
pub const PRUNE_ENTRIES: u64 = 100;
/// The greatest integer stored: Durable Object SQLite hands integers to JavaScript as doubles.
const MAX_INTEGER: u64 = (1 << 53) - 1;
const DAY_MS: u64 = 86_400_000;

/// How a store keeps its stages, from the Worker's vars.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    history_days: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self { history_days: DEFAULT_HISTORY_DAYS }
    }
}

impl Config {
    /// Keep `days` of history (1 to 3,650); `None` for any other number.
    pub fn with_history_days(days: u32) -> Option<Self> {
        HISTORY_DAYS.contains(&days).then_some(Self { history_days: days })
    }

    pub fn history_days(&self) -> u32 {
        self.history_days
    }
}

/// Answer one request to a stage object. The platform runs each call in one transaction and
/// rolls it back when this returns `Err`.
pub fn handle<S: Sql + ?Sized>(
    sql: &S,
    now_ms: u64,
    config: &Config,
    request: &Request,
) -> Result<Response, SqlError> {
    let Some(Target::Stage { rest, .. }) = split(&request.path) else {
        return Ok(not_found());
    };
    let horizon = now_ms.saturating_sub(u64::from(config.history_days) * DAY_MS);
    let stage = Stage { sql, now: now_ms, horizon };
    let answer = match (request.method, rest.as_slice()) {
        (Method::Post, ["lease"]) => stage.take(request),
        (Method::Put, ["lease", token]) => stage.renew(token),
        (Method::Delete, ["lease", token]) => stage.release(token),
        (Method::Delete, ["lease"]) => stage.break_lease(request),
        (Method::Get, ["rows"]) => stage.rows(request),
        (Method::Put, ["rows", fqn]) => stage.write(request, Write::Put(fqn)),
        (Method::Delete, ["rows", fqn]) => stage.write(request, Write::Delete(fqn)),
        (Method::Get, ["keyring"]) => stage.keyring(),
        (Method::Get, ["outputs"]) => stage.outputs(),
        (Method::Put, ["outputs"]) => stage.write(request, Write::Outputs),
        (Method::Delete, ["outputs"]) => stage.write(request, Write::DeleteOutputs),
        (Method::Put, ["keyring"]) => stage.write(request, Write::Keyring),
        (Method::Get, ["moved"]) => stage.moved(),
        (Method::Put, ["moved"]) => stage.write(request, Write::Moved),
        (Method::Delete, ["moved"]) => stage.write(request, Write::ClearMoved),
        (Method::Put, ["migrated"]) => stage.write(request, Write::Migrated),
        (Method::Get, ["summary"]) => stage.summary(),
        (Method::Get, ["history"]) => stage.history(request),
        (Method::Put, ["history", seq]) => stage.write(request, Write::Reseal(seq)),
        _ => Ok(not_found()),
    };
    match answer {
        Ok(response) | Err(Stop::Answer(response)) => Ok(response),
        Err(Stop::Sql(error)) => Err(error),
    }
}

/// Why a request stopped early: an answer to send (nothing was written), or a SQL failure.
enum Stop {
    Answer(Response),
    Sql(SqlError),
}

impl From<SqlError> for Stop {
    fn from(error: SqlError) -> Self {
        Self::Sql(error)
    }
}

type Step<T> = Result<T, Stop>;

fn refuse(status: u16, error: &str, message: impl Into<String>) -> Stop {
    Stop::Answer(Response::error(status, &ErrorBody::new(error, message)))
}

fn bad(message: impl Into<String>) -> Stop {
    refuse(400, "bad_request", message)
}

fn internal(message: impl Into<String>) -> Stop {
    refuse(500, "internal", message)
}

fn lease_lost(holder: Option<String>) -> Stop {
    let message = match &holder {
        Some(holder) => format!("the lease is held by {holder}"),
        None => "the lease was released or broken".to_owned(),
    };
    let mut body = ErrorBody::new("lease_lost", message);
    body.holder = holder;
    Stop::Answer(Response::error(409, &body))
}

/// A holder: 1 to `max` bytes, no control characters.
fn check_text(what: &str, text: &str, max: usize) -> Step<()> {
    if text.is_empty() || text.len() > max || text.chars().any(char::is_control) {
        return Err(bad(format!("{what} must be 1 to {max} bytes, without control characters")));
    }
    Ok(())
}

/// A nonce or request id: 1 to 128 visible ASCII characters.
fn check_id(what: &str, id: &str) -> Step<()> {
    if id.is_empty() || id.len() > MAX_ID_LEN || !id.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(bad(format!("{what} must be 1 to {MAX_ID_LEN} visible ASCII characters")));
    }
    Ok(())
}

fn json_body<T: DeserializeOwned>(request: &Request) -> Step<T> {
    serde_json::from_slice(&request.body).map_err(|e| bad(format!("bad JSON body: {e}")))
}

fn parse_token(text: &str) -> Step<u64> {
    text.parse().map_err(|_| bad("a lease token is a number"))
}

fn columns<const N: usize>(row: Row) -> Step<[Value; N]> {
    row.try_into().map_err(|_| internal("a query returned the wrong number of columns"))
}

/// A value stored as bytes (Durable Objects may hand back text for a blob of UTF-8).
fn bytes_of(value: Value) -> Option<Vec<u8>> {
    match value {
        Value::Blob(bytes) => Some(bytes),
        Value::Text(text) => Some(text.into_bytes()),
        _ => None,
    }
}

/// The stage's single meta row.
struct Meta {
    /// The last token issued; 0 before the first lease.
    token: u64,
    holder: Option<String>,
    nonce: Option<String>,
    expires_at: u64,
    ttl_ms: u64,
    moved: Option<String>,
}

impl Meta {
    /// Another run may not take the lease.
    fn live(&self, now: u64) -> bool {
        self.holder.is_some() && self.expires_at > now
    }

    /// `token` may write and renew: no run has taken the lease since, and it was not released
    /// or broken. Expiry alone does not end it.
    fn current(&self, token: u64) -> bool {
        self.holder.is_some() && self.token == token
    }
}

enum Write<'a> {
    Put(&'a str),
    Delete(&'a str),
    Keyring,
    Outputs,
    DeleteOutputs,
    /// Re-seal a log entry in place (rotation). Not logged.
    Reseal(&'a str),
    /// Set the moved marker: the body names the store the stage moved to.
    Moved,
    ClearMoved,
    /// Log that the stage was copied in from the store the body names; the log starts there.
    Migrated,
}

/// The log's names for the keyring and the outputs record, which no resource id can take.
const KEYRING: &str = ".keyring";
const OUTPUTS: &str = ".outputs";
const MOVED: &str = ".moved";
/// The longest moved marker or migrated-from name.
pub const MAX_STORE_NAME_LEN: usize = 256;

const CREATE: [&str; 5] = [
    "CREATE TABLE IF NOT EXISTS state_meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        schema INTEGER NOT NULL,
        token INTEGER NOT NULL,
        holder TEXT,
        nonce TEXT,
        since INTEGER,
        expires_at INTEGER,
        ttl_ms INTEGER,
        keyring BLOB,
        outputs BLOB,
        moved TEXT,
        broke_request TEXT,
        broke_holder TEXT,
        log_seq INTEGER NOT NULL DEFAULT 0,
        log_at INTEGER NOT NULL DEFAULT 0,
        log_floor INTEGER NOT NULL DEFAULT 0
    )",
    "CREATE TABLE IF NOT EXISTS state_rows (fqn TEXT PRIMARY KEY, bytes BLOB NOT NULL)",
    "CREATE TABLE IF NOT EXISTS state_requests (id TEXT PRIMARY KEY)",
    "CREATE TABLE IF NOT EXISTS state_log (
        seq INTEGER PRIMARY KEY,
        at INTEGER NOT NULL,
        holder TEXT NOT NULL,
        token INTEGER NOT NULL,
        request TEXT NOT NULL,
        op TEXT NOT NULL,
        fqn TEXT,
        bytes BLOB
    )",
    "CREATE INDEX IF NOT EXISTS state_log_by_fqn ON state_log (fqn, seq)",
];

// SQLite breaks ties on the rowid (seq). Since append never decreases at, this is seq order.
const CREATE_LOG_BY_AT: &str = "CREATE INDEX IF NOT EXISTS state_log_by_at ON state_log (at)";

/// Entries a write prunes: older than the horizon (`?1`), and not needed to rebuild the stage at
/// any seq inside it. An fqn keeps its newest entry older than the horizon, its baseline,
/// unless that is a delete with nothing older left: then the fqn is absent either way.
/// Times never decrease, so if the next entry for this fqn hasn't expired, no later one has.
const PRUNE: &str = "DELETE FROM state_log WHERE seq IN (
    SELECT o.seq FROM state_log o
    WHERE o.at < ?1 AND (
        o.fqn IS NULL
        OR (
            SELECT n.at FROM state_log n WHERE n.fqn = o.fqn AND n.seq > o.seq
            ORDER BY n.seq LIMIT 1
        ) < ?1
        OR (
            o.op IN ('delete', 'delete_outputs')
            AND NOT EXISTS (SELECT 1 FROM state_log x WHERE x.fqn = o.fqn AND x.seq < o.seq)
        )
    )
    ORDER BY o.at, o.seq LIMIT ?2
)";

const CLEAR_LEASE: &str = "UPDATE state_meta
    SET holder = NULL, nonce = NULL, since = NULL, expires_at = NULL, ttl_ms = NULL
    WHERE id = 1";

struct Stage<'s, S: ?Sized> {
    sql: &'s S,
    now: u64,
    /// Log entries older than this may be pruned.
    horizon: u64,
}

impl<S: Sql + ?Sized> Stage<'_, S> {
    /// Whether the stage has ever stored anything. Reads of a stage that has not answer empty
    /// without creating its tables.
    fn exists(&self) -> Step<bool> {
        let rows = self.sql.query(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'state_meta'",
            &[],
        )?;
        Ok(!rows.is_empty())
    }

    fn meta(&self) -> Step<Option<Meta>> {
        if !self.exists()? {
            return Ok(None);
        }
        let row = self
            .sql
            .query(
                "SELECT schema, token, holder, nonce, expires_at, ttl_ms, moved
                 FROM state_meta WHERE id = 1",
                &[],
            )?
            .into_iter()
            .next()
            .ok_or_else(|| internal("the stage has no meta row"))?;
        let [schema, token, holder, nonce, expires_at, ttl_ms, moved] = columns(row)?;
        let schema = schema.as_u64().unwrap_or(0);
        if schema > u64::from(SCHEMA) {
            return Err(internal(format!(
                "this stage was written by a newer store (schema {schema}, this store knows \
                 {SCHEMA}); upgrade it with `state init`"
            )));
        }
        Ok(Some(Meta {
            token: token.as_u64().unwrap_or(0),
            holder: holder.into_text(),
            nonce: nonce.into_text(),
            expires_at: expires_at.as_u64().unwrap_or(0),
            ttl_ms: ttl_ms.as_u64().unwrap_or(0),
            moved: moved.into_text(),
        }))
    }

    fn create(&self) -> Step<Meta> {
        for statement in CREATE {
            self.sql.exec(statement, &[])?;
        }
        self.sql.exec(
            "INSERT INTO state_meta (id, schema, token) VALUES (1, ?1, 0)
             ON CONFLICT (id) DO NOTHING",
            &[Value::int(u64::from(SCHEMA))],
        )?;
        self.meta()?.ok_or_else(|| internal("the stage's tables were not created"))
    }

    fn end_lease(&self) -> Step<()> {
        self.sql.exec(CLEAR_LEASE, &[])?;
        self.sql.exec("DELETE FROM state_requests", &[])?;
        Ok(())
    }

    fn take(&self, request: &Request) -> Step<Response> {
        let take: TakeLease = json_body(request)?;
        check_text("holder", &take.holder, MAX_HOLDER_LEN)?;
        check_id("nonce", &take.nonce)?;
        if !(MIN_TTL_MS..=MAX_TTL_MS).contains(&take.ttl_ms) {
            return Err(bad(format!(
                "ttl_ms must be between {MIN_TTL_MS} and {MAX_TTL_MS}, not {}",
                take.ttl_ms
            )));
        }
        let meta = match self.meta()? {
            Some(meta) => meta,
            None => self.create()?,
        };
        if meta.live(self.now) {
            if meta.nonce.as_deref() == Some(take.nonce.as_str()) {
                let lease = Lease { token: meta.token, expires_at: meta.expires_at };
                return Ok(Response::json(200, &lease));
            }
            let holder = meta.holder.unwrap_or_default();
            let mut body = ErrorBody::new("lease_held", format!("the lease is held by {holder}"));
            body.holder = Some(holder);
            body.expires_at = Some(meta.expires_at);
            return Err(Stop::Answer(Response::error(409, &body)));
        }
        // Existing stages skip create(). Install the index on the next lease, not on every write.
        self.sql.exec(CREATE_LOG_BY_AT, &[])?;
        let lease = Lease {
            token: meta.token.saturating_add(1),
            expires_at: self.now.saturating_add(take.ttl_ms),
        };
        self.sql.exec(
            "UPDATE state_meta
             SET token = ?1, holder = ?2, nonce = ?3, since = ?4, expires_at = ?5, ttl_ms = ?6
             WHERE id = 1",
            &[
                Value::int(lease.token),
                Value::text(take.holder),
                Value::text(take.nonce),
                Value::int(self.now),
                Value::int(lease.expires_at),
                Value::int(take.ttl_ms),
            ],
        )?;
        self.sql.exec("DELETE FROM state_requests", &[])?;
        Ok(Response::json(200, &lease))
    }

    fn renew(&self, token: &str) -> Step<Response> {
        let token = parse_token(token)?;
        let meta = self.meta()?.ok_or_else(|| lease_lost(None))?;
        if !meta.current(token) {
            return Err(lease_lost(meta.holder));
        }
        let expires_at = self.now.saturating_add(meta.ttl_ms);
        self.sql.exec(
            "UPDATE state_meta SET expires_at = ?1 WHERE id = 1",
            &[Value::int(expires_at)],
        )?;
        Ok(Response::json(200, &Lease { token, expires_at }))
    }

    /// Releasing a lease that is no longer current changes nothing: it is not ours to end.
    fn release(&self, token: &str) -> Step<Response> {
        let token = parse_token(token)?;
        if let Some(meta) = self.meta()?
            && meta.current(token)
        {
            self.end_lease()?;
        }
        Ok(Response::empty())
    }

    /// `unlock`: end whatever lease there is. Its token is never valid again, since the next
    /// take issues a greater one. A repeat of the same request (its `gesta-request` id) answers
    /// the holder the first one broke, so a lost answer is not reported as "not locked".
    fn break_lease(&self, request: &Request) -> Step<Response> {
        let id = request.header_value(REQUEST_HEADER);
        if let Some(id) = id {
            check_id("request id", id)?;
        }
        let Some(meta) = self.meta()? else {
            return Ok(Response::json(200, &Broken { holder: None }));
        };
        if let Some(id) = id {
            let row = self.sql.query(
                "SELECT broke_holder FROM state_meta WHERE id = 1 AND broke_request = ?1",
                &[Value::text(id)],
            )?;
            if let Some(row) = row.into_iter().next() {
                let [holder] = columns(row)?;
                return Ok(Response::json(200, &Broken { holder: holder.into_text() }));
            }
        }
        if meta.holder.is_some() {
            self.end_lease()?;
        }
        if let Some(id) = id {
            self.sql.exec(
                "UPDATE state_meta SET broke_request = ?1, broke_holder = ?2 WHERE id = 1",
                &[Value::text(id), meta.holder.clone().map_or(Value::Null, Value::text)],
            )?;
        }
        Ok(Response::json(200, &Broken { holder: meta.holder }))
    }

    fn rows(&self, request: &Request) -> Step<Response> {
        let after = request.query_value("after").unwrap_or("");
        let limit = match request.query_value("limit") {
            None => PAGE_ROWS,
            Some(text) => text
                .parse::<usize>()
                .ok()
                .filter(|n| (1..=PAGE_ROWS).contains(n))
                .ok_or_else(|| bad(format!("limit must be 1 to {PAGE_ROWS}")))?,
        };
        if self.meta()?.is_none() {
            return Ok(Response::json(200, &RowsPage { rows: Vec::new(), next: None }));
        }
        let found = self.sql.query(
            "SELECT fqn, bytes FROM state_rows WHERE fqn > ?1 ORDER BY fqn LIMIT ?2",
            &[Value::text(after), Value::int(u64::try_from(limit + 1).unwrap_or(u64::MAX))],
        )?;
        let (mut rows, mut bytes, mut more) = (Vec::new(), 0usize, false);
        for row in found {
            let [fqn, value] = columns(row)?;
            let fqn = fqn.into_text().ok_or_else(|| internal("a row has no fqn"))?;
            let value = bytes_of(value).ok_or_else(|| internal("a row has no bytes"))?;
            if rows.len() == limit || (!rows.is_empty() && bytes + value.len() > PAGE_BYTES) {
                more = true;
                break;
            }
            bytes += value.len();
            rows.push(StoredRow { fqn, bytes: value });
        }
        let next = if more { rows.last().map(|row| row.fqn.clone()) } else { None };
        Ok(Response::json(200, &RowsPage { rows, next }))
    }

    fn keyring(&self) -> Step<Response> {
        self.record("SELECT keyring FROM state_meta WHERE id = 1", "the stage has no keyring")
    }

    fn moved(&self) -> Step<Response> {
        self.record("SELECT moved FROM state_meta WHERE id = 1", "the stage has not moved")
    }

    fn outputs(&self) -> Step<Response> {
        self.record(
            "SELECT outputs FROM state_meta WHERE id = 1",
            "the stage has no outputs record",
        )
    }

    /// A record kept in the meta row, or 404.
    fn record(&self, query: &str, missing: &str) -> Step<Response> {
        if self.meta()?.is_none() {
            return Err(refuse(404, "not_found", missing));
        }
        let record = self
            .sql
            .query(query, &[])?
            .into_iter()
            .next()
            .and_then(|row| row.into_iter().next())
            .and_then(bytes_of);
        match record {
            Some(bytes) => Ok(Response::bytes(bytes)),
            None => Err(refuse(404, "not_found", missing)),
        }
    }

    fn history(&self, request: &Request) -> Step<Response> {
        let before = match request.query_value("before") {
            None => MAX_INTEGER,
            Some(text) => text.parse::<u64>().map_err(|_| bad("before is a seq"))?,
        };
        let limit = match request.query_value("limit") {
            None => PAGE_ROWS,
            Some(text) => text
                .parse::<usize>()
                .ok()
                .filter(|n| (1..=PAGE_ROWS).contains(n))
                .ok_or_else(|| bad(format!("limit must be 1 to {PAGE_ROWS}")))?,
        };
        if self.meta()?.is_none() {
            let page = HistoryPage { entries: Vec::new(), next: None, restorable_from: None };
            return Ok(Response::json(200, &page));
        }
        let found = self.sql.query(
            "SELECT seq, at, holder, op, fqn, bytes FROM state_log
             WHERE seq < ?1 ORDER BY seq DESC LIMIT ?2",
            &[Value::int(before), Value::int(u64::try_from(limit + 1).unwrap_or(u64::MAX))],
        )?;
        let (mut entries, mut size, mut more) = (Vec::new(), 0usize, false);
        for row in found {
            let [seq, at, holder, op, fqn, bytes] = columns(row)?;
            let bytes = bytes_of(bytes);
            let len = bytes.as_ref().map_or(0, Vec::len);
            if entries.len() == limit || (!entries.is_empty() && size + len > PAGE_BYTES) {
                more = true;
                break;
            }
            size += len;
            entries.push(LogEntry {
                seq: seq.as_u64().ok_or_else(|| internal("a log entry has no seq"))?,
                at: at.as_u64().unwrap_or(0),
                holder: holder.into_text().unwrap_or_default(),
                op: op.into_text().unwrap_or_default(),
                fqn: fqn.into_text(),
                bytes,
            });
        }
        let next = if more { entries.last().map(|e| e.seq) } else { None };
        let floor = self.integer("SELECT log_floor FROM state_meta WHERE id = 1", &[])?;
        let restorable_from = self
            .sql
            .query(
                "SELECT seq FROM state_log WHERE at >= ?1 AND seq >= ?2 ORDER BY seq LIMIT 1",
                &[Value::int(self.horizon), Value::int(floor.unwrap_or(0))],
            )?
            .into_iter()
            .next()
            .and_then(|row| row.into_iter().next())
            .and_then(|seq| seq.as_u64());
        Ok(Response::json(200, &HistoryPage { entries, next, restorable_from }))
    }

    /// The first column of the first row, as an integer.
    fn integer(&self, query: &str, params: &[Value]) -> Step<Option<u64>> {
        Ok(self
            .sql
            .query(query, params)?
            .into_iter()
            .next()
            .and_then(|row| row.into_iter().next())
            .and_then(|value| value.as_u64()))
    }

    /// Append a log entry for a write under `token` by `holder`, then prune.
    #[allow(clippy::too_many_arguments)]
    fn append(
        &self,
        holder: &str,
        token: u64,
        request: &str,
        op: &str,
        fqn: Option<&str>,
        bytes: Option<Vec<u8>>,
    ) -> Step<()> {
        let row = self
            .sql
            .query("SELECT log_seq, log_at FROM state_meta WHERE id = 1", &[])?
            .into_iter()
            .next()
            .ok_or_else(|| internal("the stage has no meta row"))?;
        let [seq, at] = columns(row)?;
        let seq = seq.as_u64().unwrap_or(0).saturating_add(1);
        // The store's clock may step back; the log's times never do.
        let at = at.as_u64().unwrap_or(0).max(self.now);
        self.sql.exec(
            "UPDATE state_meta SET log_seq = ?1, log_at = ?2 WHERE id = 1",
            &[Value::int(seq), Value::int(at)],
        )?;
        self.sql.exec(
            "INSERT INTO state_log (seq, at, holder, token, request, op, fqn, bytes)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            &[
                Value::int(seq),
                Value::int(at),
                Value::text(holder),
                Value::int(token),
                Value::text(request),
                Value::text(op),
                fqn.map_or(Value::Null, Value::text),
                bytes.map_or(Value::Null, Value::Blob),
            ],
        )?;
        self.sql.exec(PRUNE, &[Value::int(self.horizon), Value::int(PRUNE_ENTRIES)])?;
        Ok(())
    }

    fn summary(&self) -> Step<Response> {
        let Some(meta) = self.meta()? else {
            return Ok(Response::json(
                200,
                &Summary { rows: 0, holder: None, expires_at: None, moved: None },
            ));
        };
        let rows = self
            .sql
            .query("SELECT COUNT(*) FROM state_rows", &[])?
            .into_iter()
            .next()
            .and_then(|row| row.into_iter().next())
            .and_then(|count| count.as_u64())
            .unwrap_or(0);
        let live = meta.live(self.now);
        Ok(Response::json(
            200,
            &Summary {
                rows,
                expires_at: live.then_some(meta.expires_at),
                holder: meta.holder.filter(|_| live),
                moved: meta.moved,
            },
        ))
    }

    fn write(&self, request: &Request, write: Write<'_>) -> Step<Response> {
        let token = parse_token(
            request.header_value(LEASE_HEADER).ok_or_else(|| bad("a write needs its lease"))?,
        )?;
        let id = request.header_value(REQUEST_HEADER).ok_or_else(|| bad("a write needs an id"))?;
        check_id("the request id", id)?;
        let fqn = match write {
            Write::Put(segment) | Write::Delete(segment) => Some(
                decode_segment(segment)
                    .filter(|fqn| valid_fqn(fqn))
                    .ok_or_else(|| bad("not a resource id"))?,
            ),
            Write::Keyring
            | Write::Outputs
            | Write::DeleteOutputs
            | Write::Reseal(_)
            | Write::Moved
            | Write::ClearMoved
            | Write::Migrated => None,
        };
        let name = match write {
            Write::Moved | Write::Migrated => {
                let name = std::str::from_utf8(&request.body).map_err(|_| bad("not UTF-8"))?;
                check_text("the store's name", name, MAX_STORE_NAME_LEN)?;
                Some(name.to_owned())
            }
            _ => None,
        };
        let reseal = match write {
            Write::Reseal(seq) => Some(seq.parse::<u64>().map_err(|_| bad("not a log seq"))?),
            _ => None,
        };
        let deletes = matches!(write, Write::Delete(_) | Write::DeleteOutputs | Write::ClearMoved);
        if !deletes && request.body.len() > MAX_VALUE_BYTES {
            return Err(refuse(
                413,
                "too_large",
                format!("a value may be up to {MAX_VALUE_BYTES} bytes"),
            ));
        }
        let meta = self.meta()?.ok_or_else(|| lease_lost(None))?;
        if !meta.current(token) {
            return Err(lease_lost(meta.holder));
        }
        let holder = meta.holder.unwrap_or_default();
        let seen =
            self.sql.query("SELECT 1 FROM state_requests WHERE id = ?1", &[Value::text(id)])?;
        if !seen.is_empty() {
            return Ok(Response::empty());
        }
        let body = Value::Blob(request.body.clone());
        match (write, fqn) {
            (Write::Put(_), Some(fqn)) => {
                self.sql.exec(
                    "INSERT INTO state_rows (fqn, bytes) VALUES (?1, ?2)
                     ON CONFLICT (fqn) DO UPDATE SET bytes = excluded.bytes",
                    &[Value::text(&fqn), body],
                )?;
                let bytes = Some(request.body.clone());
                self.append(&holder, token, id, "put", Some(&fqn), bytes)?;
            }
            (Write::Delete(_), Some(fqn)) => {
                self.sql.exec("DELETE FROM state_rows WHERE fqn = ?1", &[Value::text(&fqn)])?;
                self.append(&holder, token, id, "delete", Some(&fqn), None)?;
            }
            (Write::Keyring, _) => {
                self.sql.exec("UPDATE state_meta SET keyring = ?1 WHERE id = 1", &[body])?;
                let summary = keyring_summary(&request.body);
                self.append(&holder, token, id, "keyring", Some(KEYRING), summary)?;
            }
            (Write::Outputs, _) => {
                self.sql.exec("UPDATE state_meta SET outputs = ?1 WHERE id = 1", &[body])?;
                let bytes = Some(request.body.clone());
                self.append(&holder, token, id, "outputs", Some(OUTPUTS), bytes)?;
            }
            (Write::DeleteOutputs, _) => {
                self.sql.exec("UPDATE state_meta SET outputs = NULL WHERE id = 1", &[])?;
                self.append(&holder, token, id, "delete_outputs", Some(OUTPUTS), None)?;
            }
            (Write::Moved, _) => {
                let name = name.ok_or_else(|| internal("a marker without a name"))?;
                self.sql
                    .exec("UPDATE state_meta SET moved = ?1 WHERE id = 1", &[Value::text(&name)])?;
                self.append(&holder, token, id, "moved", Some(MOVED), Some(name.into_bytes()))?;
            }
            (Write::ClearMoved, _) => {
                self.sql.exec("UPDATE state_meta SET moved = NULL WHERE id = 1", &[])?;
                self.append(&holder, token, id, "moved", Some(MOVED), None)?;
            }
            (Write::Migrated, _) => {
                let name = name.ok_or_else(|| internal("a migrated entry without a name"))?;
                self.append(&holder, token, id, "migrated", None, Some(name.into_bytes()))?;
                // A restore cannot reach back past the copy: what came before is another
                // store's history, or this store's from before the stage moved away.
                self.sql.exec("UPDATE state_meta SET log_floor = log_seq WHERE id = 1", &[])?;
            }
            (Write::Reseal(_), _) => {
                let seq = reseal.ok_or_else(|| internal("a re-seal without a seq"))?;
                let sealed = self.integer(
                    "SELECT seq FROM state_log
                     WHERE seq = ?1 AND op IN ('put', 'outputs') AND bytes IS NOT NULL",
                    &[Value::int(seq)],
                )?;
                if sealed.is_none() {
                    return Err(refuse(404, "not_found", format!("no sealed log entry {seq}")));
                }
                self.sql.exec(
                    "UPDATE state_log SET bytes = ?1 WHERE seq = ?2",
                    &[body, Value::int(seq)],
                )?;
            }
            _ => return Err(internal("a row write without an fqn")),
        }
        self.sql.exec("INSERT INTO state_requests (id) VALUES (?1)", &[Value::text(id)])?;
        Ok(Response::empty())
    }
}

/// What the log keeps of a keyring: its active data key and that key's wrappers, never a
/// wrapped key, so the log cannot bring back a key that was removed. `None` if it is not a
/// keyring the store can read.
fn keyring_summary(body: &[u8]) -> Option<Vec<u8>> {
    let keyring: serde_json::Value = serde_json::from_slice(body).ok()?;
    let active = keyring.get("active")?.as_str()?;
    let data_key = keyring
        .get("data_keys")?
        .as_array()?
        .iter()
        .find(|key| key.get("id").and_then(serde_json::Value::as_str) == Some(active))?;
    let wrappers = data_key
        .get("wrappings")?
        .as_array()?
        .iter()
        .filter_map(|w| w.get("wrapper").and_then(serde_json::Value::as_str))
        .map(str::to_owned)
        .collect();
    serde_json::to_vec(&KeyringSummary { active: active.to_owned(), wrappers }).ok()
}

#[test]
fn pruning_seeks_expired_entries_and_their_neighbors_without_sorting() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    for statement in CREATE.into_iter().chain([CREATE_LOG_BY_AT]) {
        db.execute(statement, []).unwrap();
    }
    let mut explain = db.prepare(&format!("EXPLAIN QUERY PLAN {PRUNE}")).unwrap();
    let plan = explain
        .query_map([1, PRUNE_ENTRIES as i64], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join("\n");
    assert!(plan.contains("SEARCH o USING INDEX state_log_by_at (at<?)"), "{plan}");
    for alias in ["n", "x"] {
        let search = format!("SEARCH {alias} ");
        let indexed =
            plan.lines().any(|line| line.starts_with(&search) && line.contains("state_log_by_fqn"));
        assert!(indexed, "{plan}");
    }
    assert!(!plan.contains("TEMP B-TREE"), "{plan}");
}
