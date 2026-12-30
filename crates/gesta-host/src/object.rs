use std::{
    borrow::Cow,
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
    sync::Arc,
};

use gesta_core::{
    Address, AggregateKit, ConsumerKit, Control, EventMeta, HandleInput, Handled, Json, LaneEvent,
    MAX_OBJECT_NAME_LEN, Message, Millis, Model, ObjectKind, Outcome, Outgoing, Queued,
    RecordInput, SagaRecord, SendMeta, StoredEvent, StreamId, TimerOp, check_command_id,
    directory::{Shape, partition_of},
    fingerprint, hlc,
};

use crate::KeyAnswer;
use crate::SqlError;
use crate::archive::{self, HistoryEntry, Log, SegmentRef};
use crate::driver::Job;
use crate::ingress::{self, SealKeys, SealPlan, Site};
use crate::observe::Outcome as JobOutcome;
use crate::vault::{DataKey, Unlocked, Wrapped};

mod compact;
mod control;
mod decide;
mod discover;
mod follow;
mod garbage;
mod keys;
mod merge;
pub(crate) mod observation;
mod park;
mod reasons;
mod recall;
mod rewrite;
mod rewritten;
mod split;
mod status;
mod watch;

use control::Absent;
use park::Arriving;

pub use compact::{CompactStep, RemovedPage};
pub use discover::{Cursor, DiscoverStep};
pub use merge::{MergeStep, PullStep};
pub use rewrite::{RewriteStep, SegmentPut};
pub use status::{LaneStatus, Outage, ProjectionStatus, STATUS_ROWS};

use crate::{
    Change, CommandRequest, CommandResponse, DeadLetter, DeliverItem, DrainPlan, DrainSummary,
    HostError, ItemOutcome, Lane, LaneChange, LaneFailure, LaneReport, NotErased, Note, Projected,
    Receipt, Refusal, Resume, Row, SCHEMA_VERSION, Snapshot, SqlConn, SqlValue, Token, projections,
    schema::{self, INDEXES, STATEMENTS, TableGroup, TableGroups},
};

#[cfg(all(test, not(target_arch = "wasm32")))]
mod query_plans;

// Seek past each lane's entire backlog in (lane, id). Fetch just its first row before
// filtering by due time: an earlier retry must hold back every later message.
macro_rules! lane_heads {
    ($select:literal) => {
        concat!(
            "WITH RECURSIVE lanes(lane) AS (
                SELECT MIN(lane) FROM gesta_outbox
                UNION ALL
                SELECT (SELECT lane FROM gesta_outbox WHERE lane > l.lane ORDER BY lane LIMIT 1)
                FROM lanes l WHERE l.lane IS NOT NULL
             ), heads AS (
                SELECT o.id, o.lane, o.next_at, o.attempts FROM lanes l CROSS JOIN gesta_outbox o
                WHERE o.id = (SELECT id FROM gesta_outbox WHERE lane = l.lane ORDER BY id LIMIT 1)
                  AND l.lane NOT IN (SELECT lane FROM gesta_lanes WHERE stopped_id IS NOT NULL)
             ) ",
            $select
        )
    };
}

const DRAIN_SUMMARY: &str =
    lane_heads!("SELECT MIN(next_at), (SELECT COUNT(*) FROM gesta_outbox) FROM heads");

// Segments never overlap. Check the end only after seeking to the closest start, even
// when the requested position is newer than the entire archive.
const HISTORY_SEGMENT: &str = "SELECT log, first, last, count, key, sha256, bytes FROM (
    SELECT * FROM gesta_segments WHERE log = ?1 AND first <= ?2 ORDER BY first DESC LIMIT 1
) WHERE sealed = 1 AND last >= ?2";

const DRAIN_JOB: &str = "drain";
/// Deletes receipts older than the retention window.
const PRUNE_JOB: &str = "prune";
/// A finished saga's: empty the object once its retention has passed.
const RETIRE_JOB: &str = "retire";
/// The local lane of a saga's outcome steps.
const LOCAL_LANE: &str = "~local";
/// The fingerprint of a receipt a delete blanked: no command's, since each is a digest. A build
/// that does not know it answers that the id was reused, and applies nothing either.
const BLANKED: &str = "";
/// Receipts deleted per prune run (more are left for the next alarm).
const PRUNE_BATCH: u64 = 5_000;
/// Job: seal old history into the archive.
const ARCHIVE_JOB: &str = "archive";
/// How long archiving waits after a failed write.
const ARCHIVE_RETRY: Millis = 30_000;
/// Job: rebuild state from history after a `STATE_REV` (view `REV`) change, a page at a time.
const REFOLD_JOB: &str = "refold";
const HOUR: Millis = 60 * 60 * 1_000;
/// Lanes starting with this are local: the object runs them itself ([`Object::run_local`]).
const LOCAL: &str = "~";
/// A timer's lane: `~timer:{key}`, one timer each.
const TIMER: &str = "~timer:";

fn timer_lane(key: &str) -> String {
    format!("{TIMER}{key}")
}
/// Command name used to fingerprint `record` calls (`$` cannot appear in registered names).
const RECORD_COMMAND: &str = "$record";

/// Largest message a policy may enqueue: its [`Queued`](gesta_core::Queued) envelope (id,
/// body, correlation id) as JSON, which is what the queue lane sends. Cloudflare Queues take
/// 128 KB a message; the margin covers the platform's own overhead. A commit that enqueues more
/// is refused with [`HostError::TooLarge`], whatever [`Limits::max_message_bytes`] allows.
pub const MAX_QUEUE_MESSAGE_BYTES: usize = 120 * 1024;

/// Delivery and size limits. The defaults suit Durable Objects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Targets drained concurrently per alarm.
    pub lanes: usize,
    /// Messages per lane per alarm.
    pub rows_per_lane: usize,
    /// Attempts before a message is dead-lettered.
    pub max_attempts: u32,
    /// First retry delay; doubles per attempt up to `max_backoff`.
    pub base_backoff: Millis,
    pub max_backoff: Millis,
    /// Dead letters in a row, in one `d1:` or `pg:` lane with nothing applied between them, that
    /// open the lane's breaker. While it is open nothing more is dead-lettered: the head is tried
    /// every `max_backoff` without counting attempts, until a batch applies. A rewrite's or a
    /// delete's batch is never dead-lettered: out of attempts, it opens the breaker by itself.
    pub breaker_dead: u32,
    /// How long a projection lane's store must be unavailable before the source reports an
    /// outage (60 s, `GESTA_PROJECTION_OUTAGE_MS`). The next unavailable result at or past
    /// this age triggers the report. Zero reports the first one. Retries do not change.
    pub projection_outage: Millis,
    /// Largest JSON value (state, event, reply) stored in one row. Durable Object SQLite refuses
    /// strings over 8 MB; this leaves room for a row's other columns and for the outbox message
    /// (and a view's inbox row) that carries an event.
    pub max_value_bytes: usize,
    /// Largest outbox message: an event or command with its envelope. A queue message is also
    /// held to [`MAX_QUEUE_MESSAGE_BYTES`].
    pub max_message_bytes: usize,
    /// Message bytes per lane per alarm (but always at least one message): bounds what a drain
    /// holds in memory and the size of one delivery request.
    pub lane_bytes: usize,
    /// Storage an object may use ([`SqlConn::database_size`]). At or above it, commands and
    /// deliveries are refused with [`HostError::StorageFull`] (senders retry later without
    /// counting attempts), while reads, drains and archiving carry on. A commit admitted below it
    /// may cross it by at most [`Limits::max_commit_bytes`], so keep the two under the platform's
    /// own limit (10 GB per Durable Object): then it is never hit inside a commit.
    pub storage_budget: u64,
    /// Most storage one commit may add (its events, receipt and outbox messages, indexes
    /// included). A command whose commit would add more is refused with
    /// [`HostError::TooLarge`] and nothing is written.
    pub max_commit_bytes: u64,
    /// How long an aggregate keeps a command's receipt. A command sent again within it returns
    /// the original receipt; after it, the command is decided again. A delete blanks the receipt
    /// and keeps its id as long ([`HostError::ReceiptDeleted`]). Never shorter than the outbox's
    /// retry window (see [`Limits::retention`]).
    pub receipt_retention: Millis,
    /// How far ahead of this object's clock a client's causal stamp may be
    /// ([`gesta_core::SendMeta::hlc`]). A stamp further ahead is refused, so a forged one
    /// cannot drag clocks into the future.
    pub max_drift: Millis,
    /// Log rows (an aggregate's events, a view's inbox) an object keeps locally when it archives
    /// ([`gesta_core::ModelBuilder::archive`]): it archives once it has a whole segment more.
    /// Above [`Limits::soft_mark`] it archives at once, and these rows too.
    pub archive_keep: u64,
    /// Most rows in one archive segment, and in one page of history (a refold step, a history
    /// read). A history no longer than this, and entirely local, is refolded within the request
    /// that finds it stale; a longer one in the background ([`Object::refold`]).
    pub segment_rows: u64,
    /// Most row bytes in one segment or page (but always at least one row): both are held in
    /// memory.
    pub segment_bytes: usize,
    /// Refold pages per alarm: bounds an alarm's work while a long history is refolded.
    pub refold_pages: usize,
    /// Most local events a compaction hands its keeper, and removes, at a time (1,000). A page is
    /// also held to [`Limits::segment_bytes`]; an archived segment is a page whole.
    pub compact_rows: u64,
    /// History rows one discovery step routes ([`Object::discover`]), or one pull reads
    /// ([`Object::pull`]); discovery also waits while a route has this many messages pending in
    /// the outbox.
    pub discover_rows: usize,
    /// Events discovery pushes to a merge key per source before the key must pull the rest, and
    /// the most one pull answers.
    pub feed_page: usize,
    /// Events a merge applies per transaction ([`Object::merge`]).
    pub merge_rows: usize,
    /// Feeds above which a merge key tells its run it is hot. Platforms keep the default.
    pub hot_feeds: u64,
    /// How long a view key keeps an event parked for a cause that neither arrives nor is
    /// skipped. It is then applied out of order, and platforms log it. Longer than the
    /// retry window to allow for redelivery.
    pub park_timeout: Millis,
    /// The backfill directory's shape. Platforms keep the default: changing it once nodes exist
    /// would strand every listing. Tests shrink it.
    pub directory: Shape,
    /// Named subjects one command may seal under. Each may create a key object, and commands
    /// come from untrusted clients: more is refused with [`HostError::TooManySubjects`].
    pub max_subjects: usize,
    /// How long a platform keeps a named subject's unwrapped key for sealing
    /// ([`crate::vault::KeyCache`]). Within it, a command may still seal under a key forgotten
    /// since: its box never opens. Reveals never use the cache.
    pub key_cache: Millis,
    /// The most instances one decision may involve (16).
    pub max_participants: usize,
    /// Attempts a decision's request makes before answering 503 `Contended` (8).
    pub decide_attempts: u32,
    /// How long a participant holds its intent before asking the primary for the outcome
    /// (10 s, `GESTA_HOLD_TIMEOUT_MS`).
    pub hold_timeout: Millis,
    /// How long after its hold the primary's `decide` job finishes an attempt whose request
    /// has not (1 s).
    pub finish_after: Millis,
    /// Sockets one object may hold ([`crate::watch`]); one more is refused with
    /// [`HostError::TooManyWatchers`]. Every pass reads each socket's attachment, so this bounds
    /// a pass's work (1,000; the platform allows 32,768).
    pub watch_max_sockets: usize,
    /// How long a socket stays open before it closes with [`crate::watch::REAUTHORIZE`], so its
    /// client passes the Worker front's checks again (1 h, `GESTA_WATCH_MAX_AGE_MS`, within
    /// [`crate::watch::MAX_AGE_RANGE`]). Sockets due within a tenth of it are closed together.
    pub watch_max_age: Millis,
    /// Most entries in one events frame (100).
    pub watch_page_rows: usize,
    /// Most entry bytes in one events frame past its first entry (1 MiB).
    pub watch_page_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            lanes: 6,
            rows_per_lane: 128,
            max_attempts: 10,
            base_backoff: 1_000,
            max_backoff: 5 * 60 * 1_000,
            breaker_dead: 3,
            projection_outage: 60_000,
            max_value_bytes: 4_000_000,
            max_message_bytes: 7_000_000,
            lane_bytes: 8_000_000,
            storage_budget: 9_000_000_000,
            max_commit_bytes: 500_000_000,
            receipt_retention: 30 * 24 * HOUR,
            max_drift: 60 * 1_000,
            archive_keep: 1_000,
            segment_rows: 10_000,
            segment_bytes: 16_000_000,
            refold_pages: 16,
            compact_rows: 1_000,
            discover_rows: 1_000,
            feed_page: 100,
            merge_rows: 200,
            hot_feeds: 1_000,
            park_timeout: 15 * 60 * 1_000,
            directory: Shape::default(),
            max_subjects: 16,
            key_cache: 60_000,
            max_participants: 16,
            decide_attempts: 8,
            hold_timeout: 10_000,
            finish_after: 1_000,
            watch_max_sockets: 1_000,
            watch_max_age: HOUR,
            watch_page_rows: 100,
            watch_page_bytes: 1 << 20,
        }
    }
}

impl Limits {
    pub(crate) fn backoff(&self, attempts: u32) -> Millis {
        let doublings = attempts.saturating_sub(1).min(32);
        self.base_backoff.saturating_mul(1 << doublings).min(self.max_backoff)
    }

    /// The longest a message can wait in an outbox between its first and last delivery attempt.
    pub fn retry_window(&self) -> Millis {
        (1..self.max_attempts.max(1))
            .map(|attempts| self.backoff(attempts))
            .fold(0, Millis::saturating_add)
    }

    /// The receipt retention in force: as configured, but at least the retry window plus an hour.
    /// A policy's command may be redelivered (its acknowledgement lost) until the retry window
    /// ends; its receipt must still be there, or the command would take effect twice.
    pub fn retention(&self) -> Millis {
        self.receipt_retention.max(self.retry_window().saturating_add(HOUR))
    }

    /// Storage above which an object archives whatever it may (70% of the budget).
    pub fn soft_mark(&self) -> u64 {
        self.storage_budget / 10 * 7
    }
}

/// A segment ready to write to the archive ([`Object::plan_archive`]).
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentPlan {
    pub segment: SegmentRef,
    pub bytes: Vec<u8>,
}

impl SegmentPlan {
    pub fn sha256(&self) -> [u8; 32] {
        archive::sha256(&self.bytes)
    }
}

/// A page of an object's history ([`Object::history_page`]).
#[derive(Debug, Clone, PartialEq)]
pub enum HistoryPage {
    /// Entries from local storage, oldest first; empty when there are no more.
    Local(Vec<HistoryEntry>),
    /// The next entries are archived: fetch this segment, then [`Object::read_segment`].
    Archived(SegmentRef),
}

/// What one step of a background refold did ([`Object::refold`]).
#[derive(Debug, Clone, PartialEq)]
pub enum RefoldStep {
    /// No refold is due.
    Idle,
    /// Folded a page: call again.
    More,
    /// The next page is archived: fetch this segment and call again with it.
    Fetch(SegmentRef),
    /// Finished: the object serves its rebuilt state.
    Done,
}

/// What an object's alarm would do now ([`Object::work`]), each piece with the time it fell
/// due.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Work {
    /// Delivery lanes whose head is due.
    pub lanes: Vec<(String, Millis)>,
    /// Background jobs due (refold, archive, ...), and local lanes whose head is due
    /// ([`Object::run_local`]), by lane name.
    pub background: Vec<(String, Millis)>,
    /// Timers not yet fired, by lane, whenever they fall due. A timer that fired and failed is
    /// retried like a delivery, and listed under `background` from then on.
    pub timers: Vec<(String, Millis)>,
    /// When the next lane or job that is not due yet falls due (timers aside).
    pub next_at: Option<Millis>,
}

/// What one local step did ([`Object::run_local`]).
#[derive(Debug, Clone, PartialEq)]
pub enum LocalStep {
    /// The lane is empty, or its head is not due.
    Idle,
    /// A timer's command for this aggregate was handled: accepted (a duplicate, if it had been
    /// already), or refused by `decide`.
    Handled { command: String, response: CommandResponse },
    /// A timer for another object fired: its message joined the end of the lane to `target`.
    Moved { target: String },
    /// A saga ran a step: a command's outcome, or a timer.
    Stepped,
}

/// What became of a message that failed.
enum Failed {
    /// "Not yet": retried later, no attempt counted.
    Deferred,
    /// The target was away, or this build does not declare it: backing off, no attempt counted.
    Unavailable,
    Retrying,
    /// Refused while the lane's breaker is open: tried again in `max_backoff`, no attempt.
    Held,
    /// [`Failed::Held`], of a rewrite's or a delete's batch.
    NotErased(NotErased),
    Dead(DeadLetter),
}

/// A handler projection's lane prefix ([`crate::handlers`]).
const SINK: &str = "sink:";
/// A compaction's keeper's lane prefix ([`crate::compaction`]). It carries recalls, which are
/// never dead-lettered ([`Object::must_retry`]).
const KEEPER: &str = "keeper:";

/// A `d1:` or `pg:` lane: one whose breaker counts dead letters.
fn has_breaker(lane: &str) -> bool {
    lane.starts_with("d1:") || lane.starts_with("pg:")
}

/// Whether an outbox body is a [`Message::Skipped`]: a dead letter's stand-in, which applies
/// nothing. Messages are internally tagged, and serde writes the tag first.
fn is_skipped(body: &str) -> bool {
    body.starts_with(r#"{"type":"skipped""#)
}

/// A method's result plus the alarm the platform must arm in the same transaction.
#[derive(Debug, Clone, PartialEq)]
pub struct Applied<T> {
    pub value: T,
    /// Earliest due job. `None` leaves the object's alarm as it is.
    pub alarm: Option<Millis>,
}

impl<T> Applied<T> {
    /// A result that needs no alarm change.
    pub fn new(value: T) -> Self {
        Self { value, alarm: None }
    }
}

struct Meta {
    version: u64,
    state: Json,
    state_rev: u32,
    /// The object's clock: the last causal stamp it committed or applied.
    hlc: u64,
}

/// One single-writer object. Cheap to construct; platforms keep one per live instance.
///
/// Not `Sync`: it caches whether its tables exist. Platforms call [`Object::invalidate`] if a
/// transaction rolls back for reasons the object did not see (it resets itself on its own errors).
pub struct Object {
    model: Arc<Model>,
    address: Address,
    name: String,
    limits: Limits,
    /// The model's vault, its roots loaded: `None` until the platform supplies it.
    vault: Option<Rc<Unlocked>>,
    registration: Cell<Option<crate::rotation::Registration>>,
    ready: Cell<bool>,
    /// The table groups the database holds ([`schema::groups`]): `None` until read, or once a
    /// rollback may have changed them.
    present: Cell<Option<TableGroups>>,
    /// A table a call that rolled back found missing: the next [`Object::prepare`] creates every
    /// table.
    heal: Cell<Option<&'static str>>,
    /// The table whose absence made a committed call create every table, until the platform asks
    /// ([`Object::take_healed`]).
    healed: Cell<Option<&'static str>>,
    /// What to warn of since [`Object::take_warnings`] last asked.
    warnings: Cell<Warnings>,
    /// Events given up because the view could not apply them, and why, since
    /// [`Object::take_refused`] last asked.
    refused: RefCell<Vec<String>>,
    pending: RefCell<Option<observation::Pending>>,
}

/// What a platform logs after a transaction ([`Object::take_warnings`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Warnings {
    /// Marks dropped to keep a message under [`gesta_core::MAX_MARKS`]: each one weakens
    /// causal order for its target.
    pub dropped_marks: usize,
    /// Parked events applied out of order after [`Limits::park_timeout`]: their cause never
    /// arrived.
    pub overdue: usize,
    /// A decision's parts applied past [`Limits::max_commit_bytes`]: decided, so not refused.
    pub oversized_parts: usize,
    /// Copies a recall dropped because the rewrite's handler could not decide them: it failed,
    /// panicked, or made something that cannot be stored.
    pub undecided: usize,
}

impl Warnings {
    pub fn any(&self) -> bool {
        self.dropped_marks > 0 || self.overdue > 0 || self.oversized_parts > 0 || self.undecided > 0
    }
}

/// How [`Object::persist`] stores a commit's receipt.
#[derive(Clone, Copy)]
struct Persisting<'a> {
    command_id: &'a str,
    print: &'a str,
    /// A decision's token, listing every part's marks; `None`: this commit's own.
    token: Option<&'a str>,
    /// A decision's parts, for the primary's receipt.
    parts: &'a [crate::Part],
    /// A participant's part: applied whatever its size, its receipt kept only if the id is free.
    part: bool,
}

impl<'a> Persisting<'a> {
    fn command(command_id: &'a str, print: &'a str) -> Self {
        Self { command_id, print, token: None, parts: &[], part: false }
    }
}

impl Object {
    /// The object at `address`. Refused if the model does not define it
    /// ([`HostError::UnknownObject`]) or if its object name is over
    /// [`gesta_core::MAX_OBJECT_NAME_LEN`] bytes ([`HostError::ObjectNameTooLong`]), which no
    /// platform can address: commands, records and reads to such an id all fail alike.
    pub fn new(model: Arc<Model>, address: Address) -> Result<Self, HostError> {
        let name = model.object_name(&address);
        if !model.contains(&address) {
            return Err(HostError::UnknownObject(name));
        }
        model.check_object_name(&address)?;
        Ok(Self {
            model,
            address,
            name,
            limits: Limits::default(),
            vault: None,
            registration: Cell::new(None),
            ready: Cell::new(false),
            present: Cell::new(None),
            heal: Cell::new(None),
            healed: Cell::new(None),
            warnings: Cell::new(Warnings::default()),
            refused: RefCell::default(),
            pending: RefCell::default(),
        })
    }

    /// Build the object an incoming object name refers to.
    pub fn from_name(model: Arc<Model>, object_name: &str) -> Result<Self, HostError> {
        let address = model
            .parse_object_name(object_name)
            .ok_or_else(|| HostError::UnknownObject(object_name.to_string()))?;
        Self::new(model, address)
    }

    /// The object a database already holds, read from its identity row: how a platform that
    /// reached an object by id, not by name, learns which object it is. `None` if the database
    /// holds none; nothing is written either way, so a stray id never creates an object.
    pub fn stored(model: Arc<Model>, conn: &dyn SqlConn) -> Result<Option<Self>, HostError> {
        let tables = conn.query(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'gesta_meta'",
            &[],
        )?;
        if tables.is_empty() {
            return Ok(None);
        }
        let rows = conn.query("SELECT kind, name, key FROM gesta_meta WHERE id = 1", &[])?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "meta");
        let kind = cols.str(0)?;
        let kind = ObjectKind::from_tag(kind)
            .ok_or_else(|| HostError::corrupt(format!("object kind {kind}")))?;
        Self::new(model, Address::new(kind, cols.str(1)?, cols.str(2)?)).map(Some)
    }

    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// The model's vault, with its roots loaded: what this object seals and unwraps with.
    pub fn with_vault(mut self, vault: Rc<Unlocked>) -> Self {
        self.vault = Some(vault);
        self
    }

    pub fn address(&self) -> &Address {
        &self.address
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn model(&self) -> &Arc<Model> {
        &self.model
    }

    /// Forget cached knowledge about storage (call after an externally caused rollback).
    pub fn invalidate(&self) {
        self.ready.set(false);
        self.present.set(None);
        self.warnings.set(Warnings::default());
        self.refused.take();
    }

    /// Forget cached knowledge about storage after rolling back a call that failed with `error`.
    /// A missing table (a write no group creation preceded) makes the next call create every
    /// table, which [`Object::take_healed`] then reports.
    pub fn rolled_back(&self, error: &HostError) {
        self.invalidate();
        // A heal that did not commit is still to do.
        if let Some(table) = self.healed.take() {
            self.heal.set(Some(table));
        }
        if let HostError::Sql(SqlError(message)) = error
            && let Some(table) = schema::missing_table(message)
        {
            self.heal.set(Some(table));
        }
    }

    /// The table whose absence made the last committed call create every table: a group created
    /// too late, which is a bug. Platforms log it; memory fails the call.
    pub fn take_healed(&self) -> Option<&'static str> {
        self.healed.take()
    }

    /// What the transactions since the last call have to warn of. Platforms log it after each
    /// transaction that commits.
    pub fn take_warnings(&self) -> Warnings {
        self.warnings.take()
    }

    /// The events this view key held and gave up since the last call, because the view could not
    /// apply them, and why: `{source}:{seq}: {error}`. Platforms ask after a committed
    /// transaction, and log each: the error can quote other instances' events, so the key's dead
    /// letter does not have it.
    pub fn take_refused(&self) -> Vec<String> {
        self.refused.take()
    }

    fn dropped_marks(&self, count: usize) {
        let mut warnings = self.warnings.get();
        warnings.dropped_marks = warnings.dropped_marks.saturating_add(count);
        self.warnings.set(warnings);
    }

    fn oversized_part(&self) {
        let mut warnings = self.warnings.get();
        warnings.oversized_parts += 1;
        self.warnings.set(warnings);
    }

    fn overdue(&self, count: usize) {
        let mut warnings = self.warnings.get();
        warnings.overdue = warnings.overdue.saturating_add(count);
        self.warnings.set(warnings);
    }

    // -----------------------------------------------------------------------------------------
    // Commands
    // -----------------------------------------------------------------------------------------

    /// Handle a command sent to this aggregate by a caller (not by a policy: those arrive through
    /// [`Object::receive`] with ids in the reserved namespace, which callers may not use).
    ///
    /// Plain sealed values under the aggregate's own subject are sealed here. A command that
    /// seals under named subjects needs their keys first: see [`Object::handle_with_keys`].
    pub fn handle(
        &self,
        conn: &dyn SqlConn,
        request: &CommandRequest,
        now: Millis,
    ) -> Result<Applied<CommandResponse>, HostError> {
        self.handle_with_keys(conn, request, &ingress::NO_KEYS, now)
    }

    /// Check a caller's sealed values before the transaction, and list what sealing them needs:
    /// the named subjects whose keys the platform fetches for [`Object::handle_with_keys`].
    /// Refused with 400 if one is malformed, if there are too many subjects, or if the model has
    /// no vault.
    pub fn plan(&self, value: &Json) -> Result<SealPlan, HostError> {
        let plan = ingress::plan(value, self.limits.max_subjects)?;
        if plan.seals() && self.model.vault().is_none() {
            return Err(HostError::NoVault);
        }
        Ok(plan)
    }

    /// [`Object::handle`] with the keys of the named subjects [`Object::plan`] listed.
    pub fn handle_with_keys(
        &self,
        conn: &dyn SqlConn,
        request: &CommandRequest,
        keys: &SealKeys,
        now: Millis,
    ) -> Result<Applied<CommandResponse>, HostError> {
        self.admit(&request.meta, now)?;
        let plan = self.plan(&request.payload)?;
        let command = Ingressing { payload: &request.payload, plan: &plan, keys };
        self.guard(|| self.handle_parts(conn, &request.command, command, &request.meta, now))
    }

    /// Append already-decided events (imports, story `given`). Idempotent by `meta.command_id`.
    pub fn record(
        &self,
        conn: &dyn SqlConn,
        events: &[Json],
        meta: &SendMeta,
        now: Millis,
    ) -> Result<Applied<CommandResponse>, HostError> {
        self.record_stored(conn, events, &[], meta, now)
    }

    /// [`Object::record`] for history written by older code: `stored_as` gives each event's kind
    /// and stored revision ([`gesta_core::RecordInput::stored_as`]). Stories' `given_stored`.
    pub fn record_stored(
        &self,
        conn: &dyn SqlConn,
        events: &[Json],
        stored_as: &[(String, u32)],
        meta: &SendMeta,
        now: Millis,
    ) -> Result<Applied<CommandResponse>, HostError> {
        self.record_with_keys(conn, events, stored_as, meta, &ingress::NO_KEYS, now)
    }

    /// [`Object::record_stored`] with the keys of the named subjects the events seal under
    /// ([`Object::plan`] of the events as one array). Recorded history is sealed as commands are.
    pub fn record_with_keys(
        &self,
        conn: &dyn SqlConn,
        events: &[Json],
        stored_as: &[(String, u32)],
        meta: &SendMeta,
        keys: &SealKeys,
        now: Millis,
    ) -> Result<Applied<CommandResponse>, HostError> {
        check_command_id(&meta.command_id)?;
        let all = Json::Array(events.to_vec());
        let plan = self.plan(&all)?;
        self.guard(|| {
            let kit = self.aggregate_kit()?;
            self.prepare(conn)?;
            let sealing = self.sealing(conn, &plan, keys)?;
            let batch = if stored_as.is_empty() {
                all.clone()
            } else {
                serde_json::json!({ "events": events, "stored_as": stored_as })
            };
            let view = sealing.view(&batch)?;
            let print = fingerprint(kit.name(), RECORD_COMMAND, &view, &meta.context);
            if let Some(response) = self.check_receipt(conn, &meta.command_id, Some(&print))? {
                return Ok(Applied::new(response));
            }
            self.refuse_if_held(conn)?;
            self.refuse_if_rewriting(conn)?;
            self.check_storage(conn)?;
            let sealed = match sealing.seal(self, &all, &meta.command_id)? {
                Cow::Owned(Json::Array(sealed)) => Cow::Owned(sealed),
                _ => Cow::Borrowed(events),
            };
            let current = self.load_aggregate(conn, kit)?;
            let commit = kit.record(RecordInput {
                id: &self.address.key,
                state: Some(&current.state),
                version: current.version,
                events: &sealed,
                stored_as,
                meta,
                now,
                hlc: hlc::next(now, current.hlc, meta.hlc),
                decision: None,
            })?;
            sealing.store(self, conn)?;
            self.persist(
                conn,
                current.version,
                commit,
                &Persisting::command(&meta.command_id, &print),
                now,
            )
        })
    }

    fn handle_parts(
        &self,
        conn: &dyn SqlConn,
        command: &str,
        ingressing: Ingressing<'_>,
        meta: &SendMeta,
        now: Millis,
    ) -> Result<Applied<CommandResponse>, HostError> {
        let kit = self.aggregate_kit()?;
        self.prepare(conn)?;
        let sealing = self.sealing(conn, ingressing.plan, ingressing.keys)?;
        let view = sealing.view(ingressing.payload)?;
        let print = fingerprint(kit.name(), command, &view, &meta.context);
        if let Some(response) = self.check_receipt(conn, &meta.command_id, Some(&print))? {
            return Ok(Applied::new(response));
        }
        // Held by a decision, or rewriting its history: refused at once, retryable.
        self.refuse_if_held(conn)?;
        self.refuse_if_rewriting(conn)?;
        self.check_storage(conn)?;
        // Sealed once, here: `decide` and everything after it see boxes only.
        let payload = sealing.seal(self, ingressing.payload, &meta.command_id)?;
        let current = self.load_aggregate(conn, kit)?;
        let handled = kit.handle(HandleInput {
            id: &self.address.key,
            state: Some(&current.state),
            version: current.version,
            command,
            payload: &payload,
            meta,
            now,
            hlc: hlc::next(now, current.hlc, meta.hlc),
        })?;
        match handled {
            // Nothing written, not even a new key (a refold above may persist; it is idempotent).
            Handled::Rejected { rejection } => {
                Ok(Applied::new(CommandResponse::Rejected { rejection }))
            }
            Handled::Accepted(commit) => {
                sealing.store(self, conn)?;
                if commit.forget_self {
                    // In the commit that records it: a key made above for this command goes too.
                    if self.model.vault().is_none() {
                        return Err(HostError::NoVault);
                    }
                    self.tombstone(conn, &format!("o:{}", self.name), now)?;
                }
                let persisting = Persisting::command(&meta.command_id, &print);
                self.persist(conn, current.version, commit, &persisting, now)
            }
        }
    }

    /// What sealing a caller's values takes inside the transaction: the named subjects' keys,
    /// and the aggregate's own key, read or made (refused with 410 if it was forgotten).
    fn sealing<'a>(
        &self,
        conn: &dyn SqlConn,
        plan: &'a SealPlan,
        keys: &SealKeys,
    ) -> Result<Sealing<'a>, HostError> {
        if !plan.seals() {
            return Ok(Sealing { plan, keys: SealKeys::default(), vault: None, made: None });
        }
        let vault = self.unlocked()?;
        let mut keys = keys.clone();
        let mut made = None;
        if plan.own() {
            let to = format!("o:{}", self.name);
            let key = match self.key_row(conn, &to)? {
                Some(KeyAnswer::Forgotten) => return Err(HostError::Forgotten { subject: to }),
                Some(KeyAnswer::Key(wrapped)) => {
                    vault.roots().unwrap(&wrapped, self.model.name(), &to)?
                }
                Some(KeyAnswer::Absent) | None => {
                    let key = DataKey::generate(self.model.name(), &to, vault.entropy())?;
                    let wrapped =
                        vault.roots().wrap(&key, self.model.name(), &to, vault.entropy())?;
                    made = Some((to, wrapped));
                    key
                }
            };
            keys.insert("own", key);
        }
        Ok(Sealing { plan, keys, vault: Some(vault), made })
    }

    /// The answer to a command id that a receipt here holds: the receipt, or a reused id, if the
    /// command it answers is not the one `print` names (`None` for a caller that knows it only by
    /// its id). One a delete blanked fails with [`HostError::ReceiptDeleted`], whatever the
    /// command: its fingerprint is gone too.
    fn check_receipt(
        &self,
        conn: &dyn SqlConn,
        command_id: &str,
        print: Option<&str>,
    ) -> Result<Option<CommandResponse>, HostError> {
        let rows = conn.query(
            "SELECT fingerprint, version, events, reply, at, token, hlc, parts
             FROM gesta_receipts WHERE command_id = ?1",
            &[command_id.into()],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "receipt");
        let stored = cols.str(0)?;
        if stored == BLANKED {
            return Err(HostError::ReceiptDeleted { command_id: command_id.to_string() });
        }
        if print.is_some_and(|print| print != stored) {
            return Ok(Some(CommandResponse::CommandIdReused {
                command_id: command_id.to_string(),
            }));
        }
        let token = cols.str(5)?.to_string();
        Ok(Some(CommandResponse::Accepted {
            receipt: Receipt {
                stream: self.stream()?,
                command_id: command_id.to_string(),
                version: cols.u64(1)?,
                events: cols.u64(2)?,
                reply: cols.json(3)?,
                at: cols.u64(4)?,
                duplicate: true,
                token_overflowed: overflowed(&token),
                token,
                hlc: cols.u64(6)?,
                parts: match cols.str(7)? {
                    "" => Vec::new(),
                    parts => serde_json::from_str(parts).map_err(HostError::corrupt)?,
                },
            },
        }))
    }

    fn persist(
        &self,
        conn: &dyn SqlConn,
        before: u64,
        commit: gesta_core::Commit,
        persisting: &Persisting<'_>,
        now: Millis,
    ) -> Result<Applied<CommandResponse>, HostError> {
        let Persisting { command_id, print, .. } = *persisting;
        let size = conn.database_size()?;
        let state = self.encode("state", &commit.state)?;
        // The object's clock after this commit: its last event's stamp (a commit that recorded
        // nothing leaves it as it was). A decision's part leaves it at the decision's last stamp.
        let stamp = commit.events.last().map(|event| event.meta.stamp());
        // The fence: a single-writer object should never see this fail, but if two writers ever
        // race (a platform bug), one of them must lose rather than fork the stream.
        let fenced = conn.query(
            "UPDATE gesta_meta SET version = ?1, state = ?2, hlc = MAX(hlc, ?4)
             WHERE id = 1 AND version = ?3 RETURNING hlc",
            &[
                SqlValue::int(commit.version),
                state.into(),
                SqlValue::int(before),
                SqlValue::int(stamp.unwrap_or(0)),
            ],
        )?;
        let Some(row) = fenced.first() else {
            return Err(HostError::Conflict { expected: before });
        };
        let clock = Cols::new(row, "meta").u64(0)?;
        self.insert_events(conn, &commit.events)?;
        let events = commit.events.len() as u64;
        let timers = commit.timers;
        self.dropped_marks(commit.dropped_marks);
        // Marks before lagging routes' deliveries are dropped: a read after the token waits
        // until backfill has applied the write. A decision's lists every part's.
        let token = match persisting.token {
            Some(token) => token.to_string(),
            None => Token::of_outbox(&commit.outbox).with_hlc(clock).encode(),
        };
        let parts = match persisting.parts {
            [] => String::new(),
            parts => serde_json::to_string(parts).map_err(HostError::corrupt)?,
        };
        let (outbox, discovering) =
            self.route_commit(conn, before, commit.version, commit.outbox, now)?;
        // A participant's part keeps a receipt only if its id is free: the part was decided, and
        // an id the caller also used for a command here must not refuse it.
        let conflict = if persisting.part { "ON CONFLICT (command_id) DO NOTHING" } else { "" };
        conn.exec(
            &format!(
                "INSERT INTO gesta_receipts
                   (command_id, fingerprint, version, events, reply, at, token, hlc, parts)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) {conflict}"
            ),
            &[
                command_id.into(),
                print.into(),
                SqlValue::int(commit.version),
                SqlValue::int(events),
                self.encode("reply", &commit.reply)?.into(),
                SqlValue::int(now),
                token.as_str().into(),
                SqlValue::int(clock),
                parts.into(),
            ],
        )?;
        let scheduled = conn.query(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO NOTHING RETURNING due_at",
            &[PRUNE_JOB.into(), SqlValue::int(now.saturating_add(self.limits.retention()))],
        )?;
        let mut alarm = match self.enqueue(conn, &outbox, now)? {
            None if !scheduled.is_empty() || discovering => self.next_alarm(conn)?,
            alarm => alarm,
        };
        if !timers.is_empty() {
            self.stage_timers(conn, &timers, now)?;
            alarm = self.next_alarm(conn)?;
        }
        if self.schedule_archive(conn, now)? | self.compact_if_due(conn, now)? {
            alarm = self.next_alarm(conn)?;
        }
        // Measured rather than estimated: what the platform counts, fan-out and indexes included.
        let added = conn.database_size()?.saturating_sub(size);
        if added > self.limits.max_commit_bytes && persisting.part {
            // Decided: a participant must not refuse its part.
            self.oversized_part();
        } else if added > self.limits.max_commit_bytes {
            return Err(HostError::TooLarge {
                what: format!("{} commit", self.name),
                bytes: usize::try_from(added).unwrap_or(usize::MAX),
                limit: usize::try_from(self.limits.max_commit_bytes).unwrap_or(usize::MAX),
            });
        }
        if let Some(pending) = self.pending.borrow_mut().as_mut() {
            pending.appended(events, added);
        }
        Ok(Applied {
            value: CommandResponse::Accepted {
                receipt: Receipt {
                    stream: self.stream()?,
                    command_id: command_id.to_string(),
                    version: commit.version,
                    events,
                    reply: commit.reply,
                    at: now,
                    duplicate: false,
                    token_overflowed: overflowed(&token),
                    token,
                    hlc: clock,
                    parts: persisting.parts.to_vec(),
                },
            },
            alarm,
        })
    }

    /// Append `events` to the log, as they are given.
    fn insert_events(&self, conn: &dyn SqlConn, events: &[StoredEvent]) -> Result<(), HostError> {
        for event in events {
            conn.exec(
                "INSERT INTO gesta_events
                    (seq, kind, rev, payload, command_id, correlation_id, at, hlc, decision)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                &[
                    SqlValue::int(event.seq),
                    event.kind.as_str().into(),
                    event.rev.into(),
                    self.encode("event", &event.payload)?.into(),
                    event.meta.command_id.as_str().into(),
                    event.meta.correlation_id.as_str().into(),
                    SqlValue::int(event.meta.at),
                    SqlValue::int(event.meta.hlc),
                    match &event.meta.decision {
                        Some(tag) => serde_json::to_string(tag).map_err(HostError::corrupt)?.into(),
                        None => SqlValue::Null,
                    },
                ],
            )?;
        }
        Ok(())
    }

    // -----------------------------------------------------------------------------------------
    // Deliveries
    // -----------------------------------------------------------------------------------------

    /// Process one delivered message: a policy's command (aggregates) or an event (consumers).
    pub fn receive(
        &self,
        conn: &dyn SqlConn,
        message: &Message,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        self.guard(|| self.receive_one(conn, message, now))
    }

    /// How to answer the sender of `message`, which this object could not take: with `error`,
    /// unless that can quote another instance's events.
    ///
    /// A view key and a saga fold events of many instances, and a panic can print the state they
    /// made of them. The sender would keep it, where a rewrite or a delete of those others never
    /// reaches. It is told where to look instead, and the platform logs the error. A policy keeps
    /// no state: its error quotes the sender's own event at most.
    pub fn refusal(&self, message: &Message, error: &HostError) -> Refusal {
        let folds =
            matches!(self.address.kind, ObjectKind::View | ObjectKind::Part | ObjectKind::Saga);
        if !folds || error.retryable() || !reasons::quotes(&self.name, error) {
            return Refusal { outcome: ItemOutcome::from_error(error), withheld: None };
        }
        let what = match message {
            Message::Event { source, event, .. }
            | Message::Control { control: Control::Feed { source, event } } => {
                format!("{source}:{}", event.seq)
            }
            Message::Skipped { source, seq, .. } => {
                format!("word that {source}:{seq} was dead-lettered")
            }
            _ => "a message".into(),
        };
        Refusal {
            outcome: ItemOutcome::failed(reasons::IN_LOG, false),
            withheld: Some(format!("{what}: {error}")),
        }
    }

    fn receive_one(
        &self,
        conn: &dyn SqlConn,
        message: &Message,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        if self.root_of().is_some() {
            return self.not_split("was sent a message for an unsplit key");
        }
        match (self.address.kind, message) {
            (ObjectKind::Aggregate, Message::Command { command, payload, meta }) => {
                let applied = match self.handle_parts(
                    conn,
                    command,
                    Ingressing::internal(payload),
                    meta,
                    now,
                ) {
                    // Applied before the delete: the sender's message is done.
                    Err(HostError::ReceiptDeleted { .. }) => {
                        return Ok(Applied::new(Note::Duplicate));
                    }
                    handled => handled?,
                };
                let note = match applied.value {
                    CommandResponse::Accepted { receipt } => Note::Accepted { receipt },
                    CommandResponse::Rejected { rejection } => {
                        Note::Rejected { command: command.clone(), rejection }
                    }
                    // Policy command ids are derived from the event; reuse means the policy is
                    // not deterministic. Retrying cannot help.
                    CommandResponse::CommandIdReused { command_id } => {
                        return Err(HostError::CommandIdReused { command_id });
                    }
                };
                Ok(Applied { value: note, alarm: applied.alarm })
            }
            (
                ObjectKind::View | ObjectKind::Part | ObjectKind::Policy | ObjectKind::Saga,
                Message::Event { source, event, marks, group },
            ) => {
                let arriving = (source.clone(), event.clone(), marks.clone(), group.clone());
                let applied = self.consume(conn, vec![arriving], now)?;
                let note = applied.value.into_iter().next().unwrap_or(Note::Duplicate);
                Ok(Applied { value: note, alarm: applied.alarm })
            }
            (
                ObjectKind::View | ObjectKind::Part,
                Message::Skipped { source, seq, error, projection: None },
            ) => self.skipped(conn, source, *seq, error, now),
            (ObjectKind::Aggregate, Message::Decided { tx, committed }) => {
                self.decided(conn, tx, *committed, now)
            }
            (ObjectKind::Aggregate, Message::Rewrite { rewrite, input, id }) => {
                self.rewrite_delivered(conn, rewrite, input, id, now)
            }
            (_, Message::Rewrite { .. }) => {
                Err(HostError::WrongMessage { object: self.name.clone(), message: "a rewrite" })
            }
            (_, Message::Decided { .. }) => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "a decision's outcome",
            }),
            (ObjectKind::Key, Message::Forget { subject }) if *subject == self.address.key => {
                let forgotten = self.key_forget(conn, now)?;
                Ok(Applied { value: Note::Applied, alarm: forgotten.alarm })
            }
            (_, Message::Forget { .. }) => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "a forget for another subject",
            }),
            (_, Message::Skipped { .. }) => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "a skipped cause",
            }),
            (_, Message::Timeout { .. } | Message::Outcome { .. }) => {
                Err(HostError::WrongMessage { object: self.name.clone(), message: "a local step" })
            }
            (_, Message::Command { .. }) => {
                Err(HostError::WrongMessage { object: self.name.clone(), message: "a command" })
            }
            // A decision needs calls to other objects: its platform runs it at the primary
            // ([`crate::decision::drive`]), never in one transaction.
            (_, Message::Decide { .. }) => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "a decision, which its platform runs",
            }),
            (_, Message::Event { .. }) => {
                Err(HostError::WrongMessage { object: self.name.clone(), message: "an event" })
            }
            (_, Message::Enqueue { .. }) => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "a queue message",
            }),
            (_, Message::Project { .. } | Message::RewriteProject { .. }) => {
                Err(HostError::WrongMessage {
                    object: self.name.clone(),
                    message: "projection statements",
                })
            }
            (
                ObjectKind::View | ObjectKind::Part,
                Message::Recall { source, rewrite, ordinal, name, input, through },
            ) => {
                let recall = recall::Recall {
                    id: 0,
                    source: source.clone(),
                    rewrite: rewrite.clone(),
                    name: name.clone(),
                    input: input.clone(),
                    through: *through,
                };
                self.recalled(conn, &recall, *ordinal, now)
            }
            (_, Message::Recall { .. }) => {
                Err(HostError::WrongMessage { object: self.name.clone(), message: "a recall" })
            }
            (_, Message::Sink { .. } | Message::RewriteSink { .. }) => {
                Err(HostError::WrongMessage {
                    object: self.name.clone(),
                    message: "a handler projection's entry",
                })
            }
            (_, Message::Control { control }) => self.control(conn, control, now),
            (ObjectKind::Projection, Message::Lane { source, lane, event, at, .. }) => {
                self.lane_reported(conn, source, lane, event, *at)
            }
            (_, Message::Lane { .. }) => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "a lane's report to a projection",
            }),
            (
                ObjectKind::View | ObjectKind::Part,
                Message::Rewritten { source, rewrite, ordinal, entries, dropped_through, done },
            ) => {
                let notice = rewritten::Notice {
                    source,
                    rewrite,
                    ordinal: *ordinal,
                    entries,
                    dropped_through: *dropped_through,
                    done: *done,
                };
                self.rewritten(conn, &notice, now)
            }
            (_, Message::Rewritten { .. }) => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "a rewrite's notice",
            }),
        }
    }

    /// Whether a delivery of several messages to this object is applied in one transaction
    /// ([`Object::receive_batch`]): at a view key. What a policy or a saga does for an event is
    /// its own transaction, and so is an aggregate's command.
    pub fn takes_batches(&self) -> bool {
        self.address.kind.folds_view()
    }

    /// Apply a delivery's `messages` to this view key, in order, in one transaction: a run of
    /// events is folded over one read of the state, which is stored once. Returns what became of
    /// each, as [`Object::receive`] would.
    ///
    /// If it fails, nothing was applied. Hand the messages over one at a time then, so that the
    /// one at fault holds back only those after it.
    pub fn receive_batch(
        &self,
        conn: &dyn SqlConn,
        messages: &[Message],
        now: Millis,
    ) -> Result<Applied<Vec<Note>>, HostError> {
        self.guard(|| {
            if self.root_of().is_some() {
                return self.not_split("was sent a message for an unsplit key");
            }
            let event = |message: &Message| matches!(message, Message::Event { .. });
            let mut notes = Vec::with_capacity(messages.len());
            let mut alarm = None;
            for run in messages.chunk_by(|a, b| event(a) && event(b)) {
                let mut arriving = Vec::with_capacity(run.len());
                for message in run {
                    if let Message::Event { source, event, marks, group } = message {
                        arriving.push((
                            source.clone(),
                            event.clone(),
                            marks.clone(),
                            group.clone(),
                        ));
                        continue;
                    }
                    let applied = self.receive(conn, message, now)?;
                    notes.push(applied.value);
                    alarm = applied.alarm.or(alarm);
                }
                if !arriving.is_empty() {
                    let applied = self.consume(conn, arriving, now)?;
                    notes.extend(applied.value);
                    alarm = applied.alarm.or(alarm);
                }
            }
            Ok(Applied { value: notes, alarm })
        })
    }

    /// Events reached this consumer: apply each not applied before, or buffer it. Returns what
    /// became of each.
    fn consume(
        &self,
        conn: &dyn SqlConn,
        arriving: Vec<Arriving>,
        now: Millis,
    ) -> Result<Applied<Vec<Note>>, HostError> {
        let kit = self.consumer_kit()?;
        self.prepare(conn)?;
        let mut notes = Vec::with_capacity(arriving.len());
        let mut events = Vec::with_capacity(arriving.len());
        let mut alarm = None;
        for (source, event, marks, group) in arriving {
            if self.is_duplicate(conn, &source, event.seq)?
                || self.gave_up(conn, &source, event.seq)?
            {
                notes.push(Some(Note::Duplicate));
                continue;
            }
            // Only a view key applies a decision's events together; to anyone else, a group is
            // meaningless.
            let group = group.filter(|_| self.address.kind.folds_view());
            // A view key waiting for, or merging, a backfill's history buffers live deliveries.
            if self.is_merge_key()
                && let Some(buffered) =
                    self.buffer_unless_done(conn, &source, &event, &marks, group.as_ref(), now)?
            {
                notes.push(Some(buffered.value));
                alarm = buffered.alarm;
                continue;
            }
            notes.push(None);
            events.push((source, event, marks, group));
        }
        if events.is_empty() {
            return Ok(Applied { value: notes.into_iter().flatten().collect(), alarm });
        }
        let applied = self.apply_each(conn, kit, &events, now)?;
        let mut placed = applied.value.into_iter();
        let notes = notes.into_iter().filter_map(|note| note.or_else(|| placed.next())).collect();
        Ok(Applied { value: notes, alarm: applied.alarm })
    }

    // -----------------------------------------------------------------------------------------
    // Outbox and drain
    // -----------------------------------------------------------------------------------------

    /// Stage `outbox` in the transaction that caused it. A message the platform could never
    /// deliver (too large, or to an object whose name is too long to address) fails the commit
    /// with [`HostError::TooLarge`], so the caller's transaction rolls back and writes nothing.
    fn enqueue(
        &self,
        conn: &dyn SqlConn,
        outbox: &[Outgoing],
        now: Millis,
    ) -> Result<Option<Millis>, HostError> {
        if outbox.is_empty() {
            return Ok(None);
        }
        for outgoing in outbox {
            let (target, body) = self.outbox_row(outgoing)?;
            conn.exec(
                "INSERT INTO gesta_outbox (target, lane, body, attempts, next_at)
                 VALUES (?1, ?1, ?2, 0, ?3)",
                &[target.into(), body.into(), SqlValue::int(now)],
            )?;
        }
        self.schedule_drain(conn, now)?;
        self.next_alarm(conn)
    }

    /// Stage `timers` in the transaction that scheduled them, in order: each in its own lane
    /// (`~timer:{key}`), replacing the key's pending timer; a cancel deletes it. A message the
    /// platform could never deliver fails the commit, as [`Object::enqueue`] does.
    fn stage_timers(
        &self,
        conn: &dyn SqlConn,
        timers: &[TimerOp],
        now: Millis,
    ) -> Result<(), HostError> {
        let mut earliest: Option<Millis> = None;
        for op in timers {
            match op {
                TimerOp::Schedule(timer) => {
                    let lane = timer_lane(&timer.key);
                    let (target, body) = self.outbox_row(&timer.outgoing)?;
                    let at = timer.when.resolve(now);
                    conn.exec("DELETE FROM gesta_outbox WHERE lane = ?1", &[lane.as_str().into()])?;
                    conn.exec(
                        "INSERT INTO gesta_outbox (target, lane, body, attempts, next_at)
                         VALUES (?1, ?2, ?3, 0, ?4)",
                        &[target.into(), lane.into(), body.into(), SqlValue::int(at)],
                    )?;
                    earliest = Some(earliest.map_or(at, |earliest| earliest.min(at)));
                }
                TimerOp::Cancel(key) => {
                    let lane = timer_lane(key);
                    conn.exec("DELETE FROM gesta_outbox WHERE lane = ?1", &[lane.into()])?;
                }
            }
        }
        if let Some(at) = earliest {
            self.schedule_drain(conn, at.max(now))?;
        }
        Ok(())
    }

    /// An outbox row's lane and body, refused with [`HostError::TooLarge`] if the platform could
    /// never deliver it.
    fn outbox_row(&self, outgoing: &Outgoing) -> Result<(String, String), HostError> {
        // A view or policy key from `keys`, or an aggregate id a policy sends to.
        if let Some(address) = outgoing.target.object() {
            // A forget names a key object, which only a model with a vault has.
            if address.kind == ObjectKind::Key && !self.model.contains(address) {
                return Err(HostError::NoVault);
            }
            self.model.check_object_name(address).map_err(|error| HostError::TooLarge {
                what: format!("the object name of {}", error.address),
                bytes: error.bytes,
                limit: MAX_OBJECT_NAME_LEN,
            })?;
        }
        let mut body = serde_json::to_string(&outgoing.message).map_err(HostError::corrupt)?;
        if body.len() > self.limits.max_message_bytes
            && let Message::RewriteProject { made_from: Some(_), .. } = &outgoing.message
        {
            // Better sent without what it is made from than not at all.
            let mut message = outgoing.message.clone();
            if let Message::RewriteProject { made_from, .. } = &mut message {
                *made_from = None;
            }
            body = serde_json::to_string(&message).map_err(HostError::corrupt)?;
        }
        if body.contains(gesta_core::sealed::SEALED) {
            let value: Json = serde_json::from_str(&body).map_err(HostError::corrupt)?;
            let what = format!("a message to {}", outgoing.target);
            ingress::check_stored(&self.name, &what, &body, &value)?;
        }
        if body.len() > self.limits.max_message_bytes {
            return Err(HostError::TooLarge {
                what: format!("a message to {}", outgoing.target),
                bytes: body.len(),
                limit: self.limits.max_message_bytes,
            });
        }
        // A queue takes far less than an outbox row: refuse now what the drain could only
        // dead-letter.
        if let Message::Enqueue { id, body, correlation_id } = &outgoing.message {
            let queued = Queued { id: id.clone(), body, correlation_id: correlation_id.clone() };
            let bytes = serde_json::to_string(&queued).map_err(HostError::corrupt)?.len();
            if bytes > MAX_QUEUE_MESSAGE_BYTES {
                return Err(HostError::TooLarge {
                    what: format!("a message to {}", outgoing.target),
                    bytes,
                    limit: MAX_QUEUE_MESSAGE_BYTES,
                });
            }
        }
        Ok((self.model.target_name(&outgoing.target), body))
    }

    /// Make the drain job due at `at`, or earlier if it already is.
    pub(super) fn schedule_drain(&self, conn: &dyn SqlConn, at: Millis) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = MIN(due_at, excluded.due_at)",
            &[DRAIN_JOB.into(), SqlValue::int(at)],
        )?;
        Ok(())
    }

    /// Re-arm the drain job for the earliest lane head, local lanes and timers included (or
    /// drop it when the outbox is empty). Returns how many rows the outbox holds.
    ///
    /// While the instance rewrites, lanes the drain holds back count for nothing: the rewrite's
    /// end makes the job due again. Otherwise a Worker's alarm would wake for them at once, plan
    /// nothing and wake again.
    fn rearm_drain(&self, conn: &dyn SqlConn, now: Millis) -> Result<u64, HostError> {
        let next = conn.query(DRAIN_SUMMARY, &[])?;
        let row = next.first().ok_or_else(|| HostError::corrupt("outbox summary"))?;
        let cols = Cols::new(row, "outbox summary");
        let due = match cols.get(0)? {
            SqlValue::Null => None,
            _ if self.rewriting(conn)?.is_some() => self.next_unheld(conn)?,
            value => Some(value.as_u64().ok_or_else(|| HostError::corrupt("outbox next_at"))?),
        };
        match due {
            None => conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[DRAIN_JOB.into()])?,
            Some(due) => conn.exec(
                "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
                 ON CONFLICT (name) DO UPDATE SET due_at = excluded.due_at",
                &[DRAIN_JOB.into(), SqlValue::int(due.max(now))],
            )?,
        }
        cols.u64(1)
    }

    /// When the earliest lane the drain does not hold back is due, while the instance rewrites.
    fn next_unheld(&self, conn: &dyn SqlConn) -> Result<Option<Millis>, HostError> {
        let heads = conn.query(lane_heads!("SELECT lane, next_at FROM heads"), &[])?;
        let mut next: Option<Millis> = None;
        for head in &heads {
            let cols = Cols::new(head, "outbox head");
            if self.held_back(conn, cols.str(0)?)? {
                continue;
            }
            let at = cols.u64(1)?;
            next = Some(next.map_or(at, |next| next.min(at)));
        }
        Ok(next)
    }

    /// Outbox row `id` (to `target`, carrying `body`) was dead-lettered. If others may wait on
    /// it (an event for a view key, a projection's statements), put `Message::Skipped` at its
    /// place in the lane, so they are dead-lettered too rather than wait forever. A dead
    /// `Skipped` is not replaced.
    fn skip_in_place(
        &self,
        conn: &dyn SqlConn,
        id: i64,
        target: &str,
        body: &str,
        now: Millis,
    ) -> Result<(), HostError> {
        let Ok(message) = serde_json::from_str::<Message>(body) else { return Ok(()) };
        // The error stays here, where a rewrite of the event finds it.
        let error = reasons::AT_SOURCE.to_string();
        let skipped = match message {
            Message::Event { source, event, .. }
                if self
                    .model
                    .parse_object_name(target)
                    .is_some_and(|address| address.kind.folds_view()) =>
            {
                Message::Skipped { source, seq: event.seq, error, projection: None }
            }
            Message::Project { projection, source, seq, .. } => {
                Message::Skipped { source, seq, error, projection: Some(projection) }
            }
            _ => return Ok(()),
        };
        let body = serde_json::to_string(&skipped).map_err(HostError::corrupt)?;
        conn.exec(
            "INSERT INTO gesta_outbox (id, target, lane, body, attempts, next_at)
             VALUES (?1, ?2, ?2, ?3, 0, ?4)",
            &[id.into(), target.into(), body.into(), SqlValue::int(now)],
        )?;
        Ok(())
    }

    /// Losing one of these messages would strand a participant, a close walk or a reported
    /// outage, or leave a view key or a keeper copies a rewrite should erase. Inspect the body
    /// only when the row would otherwise be dead-lettered.
    fn must_retry(&self, lane: &str, body: &str) -> bool {
        if lane.starts_with(decide::DECIDED_LANE) {
            return true;
        }
        match self.address.kind {
            ObjectKind::Directory | ObjectKind::Run => matches!(
                serde_json::from_str::<Message>(body),
                Ok(Message::Control { control: Control::Close { .. } | Control::Closed { .. } })
            ),
            ObjectKind::Aggregate
                if self
                    .model
                    .parse_object_name(lane)
                    .is_some_and(|address| address.kind == ObjectKind::Projection) =>
            {
                match serde_json::from_str::<Message>(body) {
                    Ok(Message::Lane { event, .. }) => match event {
                        LaneEvent::Outage { .. } | LaneEvent::Recovered => true,
                        // It replaces an error that quotes what a rewrite erased, or tells that a
                        // database still holds it.
                        LaneEvent::Stopped { error, .. } | LaneEvent::BreakerOpened { error } => {
                            [reasons::LEFT_OUT, reasons::NOT_ERASED].contains(&error.as_str())
                        }
                        LaneEvent::Resumed | LaneEvent::BreakerClosed => false,
                    },
                    _ => false,
                }
            }
            ObjectKind::Aggregate => {
                matches!(
                    serde_json::from_str::<Message>(body),
                    Ok(Message::Recall { .. } | Message::Rewritten { .. })
                )
            }
            _ => false,
        }
    }

    /// Back off without counting an attempt. A projection lane also remembers when its
    /// store first went away, independently of how far the backoff has advanced.
    fn lane_unavailable(
        &self,
        conn: &dyn SqlConn,
        lane: &str,
        now: Millis,
        changes: &mut Vec<LaneChange>,
    ) -> Result<Millis, HostError> {
        let since = if has_breaker(lane) || lane.starts_with(SINK) {
            SqlValue::int(now)
        } else {
            SqlValue::Null
        };
        let rows = conn.query(
            "INSERT INTO gesta_lanes (lane, unavailable, unavailable_since) VALUES (?1, 1, ?2)
             ON CONFLICT (lane) DO UPDATE SET unavailable = unavailable + 1,
               unavailable_since = COALESCE(unavailable_since, excluded.unavailable_since)
             RETURNING unavailable, unavailable_since, outage_reported",
            &[lane.into(), since],
        )?;
        let row = rows.first().ok_or_else(|| HostError::corrupt("unavailable lane"))?;
        let cols = Cols::new(row, "lane");
        let away = u32::try_from(cols.u64(0)?).unwrap_or(u32::MAX);
        if cols.u64(2)? == 0
            && let Some(since) = cols.get(1)?.as_u64()
        {
            let elapsed = now.saturating_sub(since);
            if elapsed >= self.limits.projection_outage {
                conn.exec(
                    "UPDATE gesta_lanes SET outage_reported = 1 WHERE lane = ?1",
                    &[lane.into()],
                )?;
                self.report_lane(conn, lane, LaneEvent::Outage { since }, now)?;
                changes.push(LaneChange {
                    lane: lane.to_string(),
                    change: Change::Outage { elapsed },
                });
            }
        }
        Ok(self.limits.backoff(away))
    }

    /// A message for a consumer this build does not declare failed ([`Object::absent`]): back its
    /// lane off without counting an attempt, or drop it if the consumer was retired. No outage is
    /// reported: the build is what is missing, not a store.
    #[allow(clippy::too_many_arguments)]
    fn fail_absent(
        &self,
        conn: &dyn SqlConn,
        id: i64,
        lane: &str,
        absent: Absent,
        error: &str,
        now: Millis,
        changes: &mut Vec<LaneChange>,
    ) -> Result<Option<Failed>, HostError> {
        if absent == Absent::Retired {
            conn.exec("DELETE FROM gesta_outbox WHERE id = ?1", &[id.into()])?;
            self.lane_answered(conn, lane, false, now, changes)?;
            return Ok(None);
        }
        let rows = conn.query(
            "INSERT INTO gesta_lanes (lane, unavailable) VALUES (?1, 1)
             ON CONFLICT (lane) DO UPDATE SET unavailable = unavailable + 1
             RETURNING unavailable",
            &[lane.into()],
        )?;
        let row = rows.first().ok_or_else(|| HostError::corrupt("absent consumer's lane"))?;
        let away = u32::try_from(Cols::new(row, "lane").u64(0)?).unwrap_or(u32::MAX);
        self.put_off(conn, id, error, now.saturating_add(self.limits.backoff(away)))?;
        Ok(Some(Failed::Unavailable))
    }

    /// Record a failed attempt at outbox row `id`: wait without counting it (`defer`), back off,
    /// or dead-letter it once it is not `retryable` or out of attempts. `None` if the row is gone.
    /// `late`: a rewrite may have changed what the error quotes ([`Object::late`]).
    fn fail_row(
        &self,
        conn: &dyn SqlConn,
        failure: &LaneFailure,
        late: bool,
        now: Millis,
        changes: &mut Vec<LaneChange>,
    ) -> Result<Option<Failed>, HostError> {
        let LaneFailure { id, ref error, retryable, defer, unavailable, answered } = *failure;
        let rows = conn.query(
            "SELECT target, body, attempts, lane FROM gesta_outbox WHERE id = ?1",
            &[id.into()],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "outbox row");
        let lane = cols.str(3)?;
        let message = serde_json::from_str::<Message>(cols.str(1)?).ok();
        let error = if late { reasons::LEFT_OUT } else { error.as_str() };
        if let Some(message) = &message
            && let Some(absent) = self.absent(conn, cols.str(0)?, message)?
        {
            return self.fail_absent(conn, id, lane, absent, error, now, changes);
        }
        if answered && (has_breaker(lane) || lane.starts_with(SINK)) {
            // A refusal or a wait for a cause breaks an unreported streak. It changes neither
            // the backoff counter nor an outage the source has already reported.
            conn.exec(
                "UPDATE gesta_lanes SET unavailable_since = NULL
                 WHERE lane = ?1 AND outage_reported = 0 AND unavailable_since IS NOT NULL",
                &[lane.into()],
            )?;
        }
        if let Some(wait) = defer {
            // "Not yet" (the target is full, or refolding): wait, but it is no attempt.
            self.put_off(conn, id, error, now.saturating_add(wait))?;
            return Ok(Some(Failed::Deferred));
        }
        if unavailable {
            let wait = self.lane_unavailable(conn, lane, now, changes)?;
            self.put_off(conn, id, error, now.saturating_add(wait))?;
            return Ok(Some(Failed::Unavailable));
        }
        let open = has_breaker(lane) && self.breaker_open(conn, lane)?;
        let attempts = u32::try_from(cols.u64(2)?).unwrap_or(u32::MAX).saturating_add(1);
        let spent = !retryable || attempts >= self.limits.max_attempts;
        if (open || spent)
            && has_breaker(lane)
            && let Some(Message::RewriteProject { projection, source, seq, rewrite, .. }) = &message
        {
            // Given up on, it would leave the database what it erases. It is sent until it is
            // taken, and the open breaker tells of it.
            if !open {
                self.open_breaker(conn, lane, reasons::NOT_ERASED, now, changes)?;
            }
            self.put_off(conn, id, error, now.saturating_add(self.limits.max_backoff))?;
            // What was sent: the statements stored, or those made again.
            let mut again = message.clone();
            if let Some(again) = &mut again {
                self.make_again(lane, again)?;
            }
            let sql: Vec<&str> = [&message, &again]
                .into_iter()
                .filter_map(|message| match message {
                    Some(Message::RewriteProject { statements, .. }) => Some(statements),
                    _ => None,
                })
                .flatten()
                .map(|statement| statement.sql.as_str())
                .collect();
            let item = projections::item(projection, *seq, source);
            return Ok(Some(Failed::NotErased(NotErased {
                projection: projection.clone(),
                rewrite: rewrite.clone(),
                error: reasons::not_erased(&item, error, &sql, lane.starts_with("pg:")),
            })));
        }
        if open && retryable {
            // The breaker is open: nothing more is dead-lettered, and the head waits.
            self.put_off(conn, id, error, now.saturating_add(self.limits.max_backoff))?;
            return Ok(Some(Failed::Held));
        }
        if lane.starts_with(SINK) && spent {
            // A handler's store never sees a gap: the entry is dead-lettered, but stays, and its
            // lane stops behind it until it is replayed or skipped.
            let (target, body) = (cols.str(0)?.to_string(), cols.str(1)?.to_string());
            conn.exec(
                "INSERT INTO gesta_dead (target, body, attempts, error, at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                &[
                    target.as_str().into(),
                    body.as_str().into(),
                    attempts.into(),
                    error.into(),
                    SqlValue::int(now),
                ],
            )?;
            conn.exec(
                "UPDATE gesta_outbox SET attempts = ?1, last_error = ?2 WHERE id = ?3",
                &[attempts.into(), error.into(), id.into()],
            )?;
            conn.exec(
                "INSERT INTO gesta_lanes (lane, stopped_id, stopped_at, stopped_error)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (lane) DO UPDATE SET stopped_id = excluded.stopped_id,
                   stopped_at = excluded.stopped_at, stopped_error = excluded.stopped_error",
                &[lane.into(), id.into(), SqlValue::int(now), error.into()],
            )?;
            let seq = message.as_ref().map_or(0, entry_seq);
            let stopped = LaneEvent::Stopped { seq, error: error.to_string() };
            self.report_lane(conn, lane, stopped, now)?;
            changes.push(LaneChange { lane: lane.to_string(), change: Change::Stopped });
            return Ok(Some(Failed::Dead(DeadLetter {
                target,
                message: serde_json::from_str(&body).unwrap_or(Json::String(body)),
                attempts,
                error: error.to_string(),
            })));
        }
        if spent && !self.must_retry(lane, cols.str(1)?) {
            let (target, body) = (cols.str(0)?.to_string(), cols.str(1)?.to_string());
            // Kept for good, and logged: a rewrite's own input and error are left out.
            let (kept, why) = match reasons::dead_letter(&target, &body, error, retryable) {
                Some((message, why)) => {
                    (serde_json::to_string(&message).map_err(HostError::corrupt)?, why)
                }
                None => (body.clone(), error.to_string()),
            };
            conn.exec(
                "INSERT INTO gesta_dead (target, body, attempts, error, at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                &[
                    target.as_str().into(),
                    kept.as_str().into(),
                    attempts.into(),
                    why.as_str().into(),
                    SqlValue::int(now),
                ],
            )?;
            conn.exec("DELETE FROM gesta_outbox WHERE id = ?1", &[id.into()])?;
            self.skip_in_place(conn, id, &target, &body, now)?;
            // A refusal that ran out of attempts counts toward the lane's breaker. A message
            // refused for good (a cause dead-lettered) is the database answering, not failing.
            if retryable && has_breaker(lane) {
                let row = conn.query(
                    "INSERT INTO gesta_lanes (lane, dead_in_row) VALUES (?1, 1)
                     ON CONFLICT (lane) DO UPDATE SET dead_in_row = dead_in_row + 1
                     RETURNING dead_in_row",
                    &[lane.into()],
                )?;
                let in_row = row.first().map(|row| Cols::new(row, "lane").u64(0)).transpose()?;
                if in_row.unwrap_or(0) >= u64::from(self.limits.breaker_dead) {
                    self.open_breaker(conn, lane, error, now, changes)?;
                }
            }
            return Ok(Some(Failed::Dead(DeadLetter {
                target,
                message: serde_json::from_str(&kept).unwrap_or(Json::String(kept)),
                attempts,
                error: why,
            })));
        }
        conn.exec(
            "UPDATE gesta_outbox SET attempts = ?1, next_at = ?2, last_error = ?3 WHERE id = ?4",
            &[
                attempts.into(),
                SqlValue::int(now.saturating_add(self.limits.backoff(attempts))),
                error.into(),
                id.into(),
            ],
        )?;
        Ok(Some(Failed::Retrying))
    }

    /// Whether an error that comes now, of what this aggregate instance sent when it had folded
    /// `rewrites` rewrites, can quote history a rewrite has changed since or is changing.
    fn late(&self, conn: &dyn SqlConn, rewrites: u64) -> Result<bool, HostError> {
        Ok(self.address.kind == ObjectKind::Aggregate
            && (self.rewrites(conn)? != rewrites || self.rewriting(conn)?.is_some()))
    }

    /// Retry outbox row `id` at `at`, without counting an attempt.
    fn put_off(
        &self,
        conn: &dyn SqlConn,
        id: i64,
        error: &str,
        at: Millis,
    ) -> Result<(), HostError> {
        conn.exec(
            "UPDATE gesta_outbox SET next_at = ?1, last_error = ?2 WHERE id = ?3",
            &[SqlValue::int(at), error.into(), id.into()],
        )?;
        Ok(())
    }

    fn remove_idle_lane(&self, conn: &dyn SqlConn, lane: &str) -> Result<(), HostError> {
        conn.exec(
            "DELETE FROM gesta_lanes WHERE lane = ?1 AND unavailable = 0 AND dead_in_row = 0
               AND unavailable_since IS NULL AND open_since IS NULL AND stopped_id IS NULL",
            &[lane.into()],
        )?;
        Ok(())
    }

    fn stopped(&self, conn: &dyn SqlConn, lane: &str) -> Result<bool, HostError> {
        let rows = conn.query(
            "SELECT 1 FROM gesta_lanes WHERE lane = ?1 AND stopped_id IS NOT NULL",
            &[lane.into()],
        )?;
        Ok(!rows.is_empty())
    }

    /// Replay or skip the entry that stopped `sink:` lane `lane` ([`Resume`]), and drain again.
    /// [`HostError::NotStopped`] if the lane is not stopped.
    pub fn resume_lane(
        &self,
        conn: &dyn SqlConn,
        lane: &str,
        resume: Resume,
        now: Millis,
    ) -> Result<Applied<LaneChange>, HostError> {
        self.guard(|| {
            let not_stopped = || HostError::NotStopped { lane: lane.to_string() };
            if !self.exists(conn)? {
                return Err(not_stopped());
            }
            self.prepare(conn)?;
            let rows = conn.query(
                "SELECT stopped_id FROM gesta_lanes WHERE lane = ?1 AND stopped_id IS NOT NULL",
                &[lane.into()],
            )?;
            let row = rows.first().ok_or_else(not_stopped)?;
            let id = Cols::new(row, "lane").i64(0)?;
            match resume {
                Resume::Replay => {
                    // Fresh attempts: refused again, it is dead-lettered again. Its dead letter
                    // goes, so an entry replayed and then written never reads as skipped.
                    conn.exec(
                        "DELETE FROM gesta_dead WHERE id = (SELECT MAX(d.id) FROM gesta_dead d
                           JOIN gesta_outbox o ON o.id = ?2
                           WHERE d.target = ?1 AND d.body = o.body)",
                        &[lane.into(), id.into()],
                    )?;
                    conn.exec(
                        "UPDATE gesta_outbox SET attempts = 0, next_at = ?2 WHERE id = ?1",
                        &[id.into(), SqlValue::int(now)],
                    )?
                }
                Resume::Skip => {
                    conn.exec("DELETE FROM gesta_outbox WHERE id = ?1", &[id.into()])?
                }
            }
            conn.exec(
                "UPDATE gesta_lanes SET stopped_id = NULL, stopped_at = NULL, stopped_error = NULL
                 WHERE lane = ?1",
                &[lane.into()],
            )?;
            self.remove_idle_lane(conn, lane)?;
            self.report_lane(conn, lane, LaneEvent::Resumed, now)?;
            self.schedule_drain(conn, now)?;
            self.wake_compaction(conn, now)?;
            let change = LaneChange { lane: lane.to_string(), change: Change::Resumed };
            Ok(Applied { value: change, alarm: self.next_alarm(conn)? })
        })
    }

    /// Whether `projection` has every event of this stream up to `through`: nothing of it at or
    /// below `through` waits in the outbox, and backfill has routed that far. With it, the
    /// events at or below `through` that were dead-lettered on their way, and whether the lane is
    /// stopped. A decision's participant must have installed the marked events first.
    pub fn projected(
        &self,
        conn: &dyn SqlConn,
        projection: &str,
        through: u64,
    ) -> Result<Projected, HostError> {
        self.guard(|| {
            let Some(lane) = self.aggregate_kit()?.projection_lane(projection) else {
                return Err(HostError::UnknownObject(format!(
                    "projection {projection} of {}",
                    self.address.name
                )));
            };
            if !self.exists(conn)? {
                return Ok(Projected { caught_up: through == 0, ..Projected::default() });
            }
            self.prepare(conn)?;
            if self.version(conn)? < through {
                return Ok(Projected::default());
            }
            // A delivery's seq: a batch's, or a handler entry's event's.
            let seq = "CASE json_extract(body, '$.type') WHEN 'project' THEN json_extract(body, '$.seq')
                         WHEN 'sink' THEN json_extract(body, '$.event.seq') END";
            let mine = format!("json_extract(body, '$.projection') = ?2 AND {seq} <= ?3");
            let params = [lane.as_str().into(), projection.into(), SqlValue::int(through)];
            let waiting = conn.query(
                &format!("SELECT 1 FROM gesta_outbox WHERE lane = ?1 AND {mine} LIMIT 1"),
                &params,
            )?;
            let route = conn.query(
                "SELECT state, through FROM gesta_routed WHERE target = ?1",
                &[gesta_core::Mark::projection_target(projection).into()],
            )?;
            let lagging = match route.first() {
                Some(row) => {
                    let cols = Cols::new(row, "route");
                    cols.str(0)? != discover::LIVE && cols.u64(1)? < through
                }
                None => false,
            };
            let mut answer = Projected {
                caught_up: waiting.is_empty() && !lagging,
                stopped: self.stopped(conn, &lane)?,
                skipped: Vec::new(),
            };
            if answer.caught_up {
                let dead = conn.query(
                    &format!(
                        "SELECT DISTINCT {seq} FROM gesta_dead WHERE target = ?1 AND {mine} ORDER BY 1"
                    ),
                    &params,
                )?;
                for row in &dead {
                    answer.skipped.push(Cols::new(row, "dead letter").u64(0)?);
                }
            }
            Ok(answer)
        })
    }

    fn breaker_open(&self, conn: &dyn SqlConn, lane: &str) -> Result<bool, HostError> {
        let rows = conn.query(
            "SELECT 1 FROM gesta_lanes WHERE lane = ?1 AND open_since IS NOT NULL",
            &[lane.into()],
        )?;
        Ok(!rows.is_empty())
    }

    /// Open the breaker of `lane`, which is closed, and report why (`error`).
    fn open_breaker(
        &self,
        conn: &dyn SqlConn,
        lane: &str,
        error: &str,
        now: Millis,
        changes: &mut Vec<LaneChange>,
    ) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO gesta_lanes (lane, open_since) VALUES (?1, ?2)
             ON CONFLICT (lane) DO UPDATE SET open_since = excluded.open_since",
            &[lane.into(), SqlValue::int(now)],
        )?;
        let opened = LaneEvent::BreakerOpened { error: error.to_string() };
        self.report_lane(conn, lane, opened, now)?;
        changes.push(LaneChange { lane: lane.to_string(), change: Change::BreakerOpened });
        Ok(())
    }

    /// A delivered prefix resets backoff. Only a confirmed application (including a duplicate)
    /// closes a breaker or clears a reported outage.
    fn lane_answered(
        &self,
        conn: &dyn SqlConn,
        lane: &str,
        applied: bool,
        now: Millis,
        changes: &mut Vec<LaneChange>,
    ) -> Result<(), HostError> {
        let rows = conn.query(
            "SELECT open_since IS NOT NULL, outage_reported, unavailable_since
             FROM gesta_lanes WHERE lane = ?1",
            &[lane.into()],
        )?;
        let Some(row) = rows.first() else { return Ok(()) };
        let cols = Cols::new(row, "lane");
        let reported = cols.u64(1)? != 0;
        if applied {
            conn.exec(
                "UPDATE gesta_lanes SET unavailable = 0, dead_in_row = 0, open_since = NULL,
                   unavailable_since = NULL, outage_reported = 0 WHERE lane = ?1",
                &[lane.into()],
            )?;
            if cols.u64(0)? != 0 {
                self.report_lane(conn, lane, LaneEvent::BreakerClosed, now)?;
                changes.push(LaneChange { lane: lane.to_string(), change: Change::BreakerClosed });
            }
            if reported {
                let elapsed = now.saturating_sub(cols.u64(2)?);
                self.report_lane(conn, lane, LaneEvent::Recovered, now)?;
                changes.push(LaneChange {
                    lane: lane.to_string(),
                    change: Change::Recovered { elapsed },
                });
            }
        } else {
            // A database answered a skip. Dropped handler entries never reached the store.
            let sql = if reported || lane.starts_with(SINK) {
                "UPDATE gesta_lanes SET unavailable = 0 WHERE lane = ?1"
            } else {
                "UPDATE gesta_lanes SET unavailable = 0, unavailable_since = NULL WHERE lane = ?1"
            };
            conn.exec(sql, &[lane.into()])?;
        }
        self.remove_idle_lane(conn, lane)
    }

    /// Refuse to write once storage reaches the budget ([`Limits::storage_budget`]).
    fn check_storage(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        let size = conn.database_size()?;
        if let Some(pending) = self.pending.borrow_mut().as_mut() {
            pending.budget(size);
        }
        if size >= self.limits.storage_budget {
            return Err(HostError::StorageFull { size, budget: self.limits.storage_budget });
        }
        Ok(())
    }

    /// When the object's earliest job is due, if it has one. A platform that arms the alarm for
    /// something of its own (a socket's deadline) arms it for the earlier of the two, so no job
    /// waits past its time. Run it in a transaction.
    pub fn next_due(&self, conn: &dyn SqlConn) -> Result<Option<Millis>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(None);
            }
            self.prepare(conn)?;
            self.next_alarm(conn)
        })
    }

    fn next_alarm(&self, conn: &dyn SqlConn) -> Result<Option<Millis>, HostError> {
        let rows = conn.query("SELECT MIN(due_at) FROM gesta_jobs", &[])?;
        match rows.first().and_then(|row| row.first()) {
            None | Some(SqlValue::Null) => Ok(None),
            Some(value) => value.as_u64().map(Some).ok_or_else(|| HostError::corrupt("job due_at")),
        }
    }

    /// Choose what to deliver now: up to `lanes` targets whose oldest message is due, each with
    /// up to `rows_per_lane` messages in order. Run it, deliver, then [`Object::complete_drain`].
    pub fn plan_drain(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<Applied<DrainPlan>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Applied::new(DrainPlan::default()));
            }
            self.prepare(conn)?;
            let discovering = self.check_routes(conn, now)?;
            // While the instance rewrites, lanes it holds back are skipped, so every head is
            // read: the held ones must not take the places of lanes that may go.
            let hold = self.rewriting(conn)?.is_some();
            let limit = match hold {
                true => SqlValue::Integer(-1),
                false => SqlValue::int(self.limits.lanes as u64),
            };
            // A lane is due when its *head* is due: later rows never overtake a backed-off head.
            // Local lanes are the object's own to run ([`Object::run_local`]).
            macro_rules! heads {
                ($columns:literal) => {
                    concat!("SELECT ", $columns, " FROM gesta_outbox o
                     WHERE o.id = (SELECT MIN(i.id) FROM gesta_outbox i WHERE i.lane = o.lane)
                       AND o.next_at <= ?1 AND o.lane NOT LIKE '~%'
                       AND o.lane NOT IN (SELECT lane FROM gesta_lanes WHERE stopped_id IS NOT NULL)
                     ORDER BY o.id LIMIT ?2")
                };
            }
            let sql = if self.pending.borrow().is_some() {
                heads!("o.lane, o.next_at")
            } else {
                heads!("o.lane")
            };
            let heads = conn.query(sql, &[SqlValue::int(now), limit])?;
            let mut plan = DrainPlan::default();
            for head in &heads {
                let target = Cols::new(head, "outbox head").str(0)?;
                if let Some(lane) = self.lane(conn, target, hold)? {
                    if let Some(pending) = self.pending.borrow_mut().as_mut()
                        && let Some(at) = head.get(1).and_then(SqlValue::as_u64)
                    {
                        pending.head(self, target, now.saturating_sub(at));
                    }
                    plan.lanes.push(lane);
                }
                if plan.lanes.len() >= self.limits.lanes {
                    break;
                }
            }
            let alarm = if discovering { self.next_alarm(conn)? } else { None };
            Ok(Applied { value: plan, alarm })
        })
    }

    /// The lane to `target` as [`Object::plan_drain`] would plan it, if its head is due: for
    /// schedulers that deliver one lane at a time (gesta-memory's explorer). Complete it with
    /// [`Object::complete_drain`].
    pub fn plan_lane(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
        target: &str,
    ) -> Result<Applied<Option<Lane>>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Applied::new(None));
            }
            self.prepare(conn)?;
            let discovering = self.check_routes(conn, now)?;
            let alarm = if discovering { self.next_alarm(conn)? } else { None };
            let head = conn.query(
                "SELECT next_at FROM gesta_outbox WHERE lane = ?1 ORDER BY id LIMIT 1",
                &[target.into()],
            )?;
            let due = match head.first() {
                Some(row) => Cols::new(row, "outbox head").u64(0)? <= now,
                None => false,
            };
            let due = due && !target.starts_with(LOCAL) && !self.stopped(conn, target)?;
            let hold = self.rewriting(conn)?.is_some();
            let lane = if due { self.lane(conn, target, hold)? } else { None };
            if lane.is_some()
                && let Some(pending) = self.pending.borrow_mut().as_mut()
                && let Some(at) =
                    head.first().and_then(|row| row.first()).and_then(SqlValue::as_u64)
            {
                pending.head(self, target, now.saturating_sub(at));
            }
            Ok(Applied { value: lane, alarm })
        })
    }

    /// Whether the head of lane `lane` carries this instance's history ([`carries_history`]),
    /// which the drain holds back while the instance rewrites.
    fn held_back(&self, conn: &dyn SqlConn, lane: &str) -> Result<bool, HostError> {
        let rows = conn.query(
            "SELECT body FROM gesta_outbox WHERE lane = ?1 ORDER BY id LIMIT 1",
            &[lane.into()],
        )?;
        match rows.first() {
            Some(row) => Ok(carries_history(&Cols::new(row, "outbox head").decode(0)?)),
            None => Ok(false),
        }
    }

    /// Up to `rows_per_lane` messages of lane `lane`, in order, cut at `lane_bytes`. The lane's
    /// target is its rows': a delivery's lane is named by it, a decision's outcomes' lane is not.
    /// While the instance rewrites (`hold`), the lane ends before the first message that carries
    /// its history.
    fn lane(&self, conn: &dyn SqlConn, lane: &str, hold: bool) -> Result<Option<Lane>, HostError> {
        // Sizes first, so a lane of large messages is cut at `lane_bytes` without loading the
        // messages past the cut.
        let sizes = conn.query(
            "SELECT id, length(body) FROM gesta_outbox WHERE lane = ?1 ORDER BY id LIMIT ?2",
            &[lane.into(), SqlValue::int(self.limits.rows_per_lane as u64)],
        )?;
        let (mut last, mut bytes) = (None, 0usize);
        for row in &sizes {
            let cols = Cols::new(row, "outbox size");
            bytes = bytes.saturating_add(usize::try_from(cols.u64(1)?).unwrap_or(usize::MAX));
            if last.is_some() && bytes > self.limits.lane_bytes {
                break;
            }
            last = Some(cols.i64(0)?);
        }
        let Some(last) = last else { return Ok(None) };
        let rows = conn.query(
            "SELECT id, body, target, attempts, last_error IS NOT NULL FROM gesta_outbox
             WHERE lane = ?1 AND id <= ?2 ORDER BY id",
            &[lane.into(), last.into()],
        )?;
        let mut items = Vec::with_capacity(rows.len());
        let mut target = lane.to_string();
        // A handler refused the head: one entry a call, until it is through.
        let narrow = match rows.first() {
            Some(head) => lane.starts_with(SINK) && Cols::new(head, "outbox head").u64(3)? > 0,
            None => false,
        };
        let failed = match rows.first() {
            Some(head) => Cols::new(head, "outbox head").u64(4)? > 0,
            None => false,
        };
        for row in &rows {
            let cols = Cols::new(row, "outbox row");
            let mut message: Message = cols.decode(1)?;
            if hold && carries_history(&message) {
                break;
            }
            if failed {
                self.make_again(lane, &mut message)?;
            }
            items.push(DeliverItem { id: cols.i64(0)?, message });
            target = cols.str(2)?.to_string();
        }
        if items.is_empty() {
            return Ok(None);
        }
        let rewrites = match self.address.kind {
            ObjectKind::Aggregate => self.rewrites(conn)?,
            _ => 0,
        };
        Ok(Some(Lane { target, items, narrow, rewrites }))
    }

    /// What this object's alarm would do at `now`, one piece at a time: for schedulers that
    /// interleave alarm steps across objects (gesta-memory's explorer). Receipt pruning is
    /// housekeeping and never counts.
    pub fn work(&self, conn: &dyn SqlConn, now: Millis) -> Result<Work, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Work::default());
            }
            let heads = conn
                .query(lane_heads!("SELECT lane, next_at, attempts FROM heads ORDER BY id"), &[])?;
            let mut work = Work::default();
            let hold = self.rewriting(conn)?.is_some();
            for head in &heads {
                let cols = Cols::new(head, "outbox head");
                let (lane, at) = (cols.str(0)?.to_string(), cols.u64(1)?);
                if hold && self.held_back(conn, &lane)? {
                    // Due once the rewrite is done: its job is the work to do.
                    continue;
                }
                if lane.starts_with(TIMER) && cols.u64(2)? == 0 {
                    work.timers.push((lane, at));
                } else if at > now {
                    work.next_at = Some(work.next_at.map_or(at, |next| next.min(at)));
                } else if lane.starts_with(LOCAL) {
                    work.background.push((lane, at));
                } else {
                    work.lanes.push((lane, at));
                }
            }
            let jobs = conn.query(
                "SELECT name, due_at FROM gesta_jobs WHERE name NOT IN (?1, ?2, ?3)
                 ORDER BY due_at",
                &[DRAIN_JOB.into(), PRUNE_JOB.into(), RETIRE_JOB.into()],
            )?;
            for job in &jobs {
                let cols = Cols::new(job, "job");
                let at = cols.u64(1)?;
                if at <= now {
                    work.background.push((cols.str(0)?.to_string(), at));
                } else {
                    work.next_at = Some(work.next_at.map_or(at, |next| next.min(at)));
                }
            }
            Ok(work)
        })
    }

    /// Record how a drain went: delete delivered rows, back off or dead-letter failures, and
    /// re-arm the drain job for whatever remains.
    pub fn complete_drain(
        &self,
        conn: &dyn SqlConn,
        reports: &[LaneReport],
        now: Millis,
    ) -> Result<Applied<DrainSummary>, HostError> {
        self.guard(|| {
            let mut summary = DrainSummary::default();
            if !self.exists(conn)? {
                return Ok(Applied::new(summary));
            }
            self.prepare(conn)?;
            for report in reports {
                // Account for the delivered prefix before a failure later in the same batch.
                // Neither SQL skips nor dropped handler entries confirm an application.
                let mut answered = BTreeMap::<String, bool>::new();
                for id in &report.delivered {
                    let deleted = conn.query(
                        "DELETE FROM gesta_outbox WHERE id = ?1
                         RETURNING body, lane, target, attempts",
                        &[(*id).into()],
                    )?;
                    let Some(row) = deleted.first() else { continue };
                    summary.delivered += 1;
                    // A participant has its outcome: the attempt's row goes once all have.
                    let cols = Cols::new(row, "outbox row");
                    let skip = report.dropped_only || is_skipped(cols.str(0)?);
                    *answered.entry(cols.str(1)?.to_string()).or_default() |= !skip;
                    if cols.str(1)?.starts_with(decide::DECIDED_LANE) {
                        self.told(conn, cols.str(0)?)?;
                    }
                    // A saga hears what became of its command once: with the row. A policy hears
                    // nothing, so a rewrite of its that failed is dead-lettered, once as well. So
                    // is a saga's command whose reply a delete removed.
                    let outcome = report.outcomes.iter().find(|(answered, _)| answered == id);
                    match (self.address.kind, outcome) {
                        (ObjectKind::Saga, Some((_, outcome))) => {
                            let sent: Message = cols.decode(0)?;
                            self.stage_outcome(conn, sent, cols.str(2)?, outcome.clone(), now)?;
                        }
                        (ObjectKind::Policy, Some((_, Outcome::Rejected { rejection }))) => {
                            let attempts = u32::try_from(cols.u64(3)?).unwrap_or(u32::MAX);
                            let dead = self.dead_rewrite(
                                conn,
                                cols.decode(0)?,
                                cols.str(2)?,
                                attempts.saturating_add(1),
                                rejection,
                                now,
                            )?;
                            summary.dead.extend(dead);
                        }
                        (ObjectKind::Saga, None) => {
                            let attempts = u32::try_from(cols.u64(3)?).unwrap_or(u32::MAX);
                            let dead = self.dead_reply(
                                conn,
                                cols.decode(0)?,
                                cols.str(2)?,
                                attempts.saturating_add(1),
                                now,
                            )?;
                            summary.dead.extend(dead);
                        }
                        _ => {}
                    }
                    // The receiver's answers (a backfill report, a `Settled`), applied once: with
                    // the row.
                    for (_, answer) in report.answers.iter().filter(|(answered, _)| answered == id)
                    {
                        self.control(conn, answer, now)?;
                    }
                }
                for (lane, applied) in &answered {
                    self.lane_answered(conn, lane, *applied, now, &mut summary.changes)?;
                }
                let Some(failure) = &report.failure else { continue };
                let late = self.late(conn, report.rewrites)?;
                match self.fail_row(conn, failure, late, now, &mut summary.changes)? {
                    None => {}
                    Some(Failed::Deferred) => summary.deferred += 1,
                    Some(Failed::Unavailable) => summary.unavailable += 1,
                    Some(Failed::Held) => summary.held += 1,
                    Some(Failed::NotErased(refused)) => {
                        summary.held += 1;
                        summary.not_erased.push(refused);
                    }
                    Some(Failed::Retrying) => summary.retrying += 1,
                    Some(Failed::Dead(dead)) => summary.dead.push(dead),
                }
            }

            if summary.delivered > 0 || !summary.dead.is_empty() {
                self.resume_discovery(conn, now)?;
                self.settle_pokes(conn, now)?;
                self.wake_compaction(conn, now)?;
            }
            summary.remaining = self.rearm_drain(conn, now)?;
            summary.pruned = self.prune_receipts(conn, now)?;
            if self.address.kind.folds_view() {
                self.release_if_due(conn, now)?;
            }
            if self.forget_if_due(conn, now)? {
                return Ok(Applied::new(summary));
            }
            Ok(Applied { value: summary, alarm: self.next_alarm(conn)? })
        })
    }

    /// A saga's snapshot shows its state and whether it finished, not its stored record.
    fn snapshot(&self, snapshot: Snapshot) -> Result<Snapshot, HostError> {
        if self.address.kind != ObjectKind::Saga {
            return Ok(snapshot);
        }
        let record = SagaRecord::decode(&snapshot.state)?;
        Ok(Snapshot { state: record.state, finished: record.finished, ..snapshot })
    }

    /// Dead-letter the rewrite or delete `sent`, which `target` answered had failed: nobody is told
    /// otherwise, and what it was to erase is still there. Its input and its error are left out:
    /// both can quote the very thing to erase, dead letters are kept and logged, and no erasure
    /// reaches them. `None` for a command or a decision, whose rejection is an answer.
    fn dead_rewrite(
        &self,
        conn: &dyn SqlConn,
        sent: Message,
        target: &str,
        attempts: u32,
        rejection: &Json,
        now: Millis,
    ) -> Result<Option<DeadLetter>, HostError> {
        let Message::Rewrite { rewrite, id, .. } = sent else { return Ok(None) };
        let failure: gesta_core::RewriteFailure =
            serde_json::from_value(rejection.clone()).map_err(HostError::corrupt)?;
        let error = format!(
            "{rewrite} failed after {} events: {}",
            failure.changed,
            reasons::stopped(&rewrite, &failure.error)
        );
        let message = Message::Rewrite { rewrite, input: Json::Null, id };
        self.dead_delivered(conn, &message, target, attempts, error, now).map(Some)
    }

    /// Dead-letter the saga's command or decision `sent`, which `target` applied, and whose reply
    /// a delete of `target` removed before the saga heard it ([`HostError::ReceiptDeleted`]): the
    /// saga hears neither a reply nor a rejection. Its payload is left out, since the delete may
    /// have erased what it holds, and nothing is to be sent again. `None` for any other message.
    fn dead_reply(
        &self,
        conn: &dyn SqlConn,
        sent: Message,
        target: &str,
        attempts: u32,
        now: Millis,
    ) -> Result<Option<DeadLetter>, HostError> {
        let (name, message) = match sent {
            Message::Command { command, meta, .. } => {
                (command.clone(), Message::Command { command, payload: Json::Null, meta })
            }
            Message::Decide { decision, meta, .. } => {
                (decision.clone(), Message::Decide { decision, payload: Json::Null, meta })
            }
            _ => return Ok(None),
        };
        let error = format!("{name} was applied, and a delete then removed its reply");
        self.dead_delivered(conn, &message, target, attempts, error, now).map(Some)
    }

    /// Keep `message` as a dead letter, though `target` took it: its sender has to be told.
    fn dead_delivered(
        &self,
        conn: &dyn SqlConn,
        message: &Message,
        target: &str,
        attempts: u32,
        error: String,
        now: Millis,
    ) -> Result<DeadLetter, HostError> {
        let message = serde_json::to_value(message).map_err(HostError::corrupt)?;
        conn.exec(
            "INSERT INTO gesta_dead (target, body, attempts, error, at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            &[
                target.into(),
                message.to_string().into(),
                attempts.into(),
                error.as_str().into(),
                SqlValue::int(now),
            ],
        )?;
        Ok(DeadLetter { target: target.to_string(), message, attempts, error })
    }

    /// The saga's command `sent` was answered with `outcome`: stage the step that hears it.
    fn stage_outcome(
        &self,
        conn: &dyn SqlConn,
        sent: Message,
        target: &str,
        outcome: Outcome,
        now: Millis,
    ) -> Result<(), HostError> {
        let (command, payload) = match sent {
            Message::Command { command, payload, .. } => (command, payload),
            // Heard by the handler of the decision's command, as a send's outcome is.
            Message::Decide { decision, payload, .. } => match self.model.decision(&decision) {
                Some(kit) => (kit.command().to_string(), payload),
                None => return Ok(()),
            },
            // Heard by the handler of the rewrite, or of the aggregate's delete, given the
            // instance and the input.
            Message::Rewrite { rewrite, input, .. } => match self.model.parse_target(target) {
                Some(gesta_core::Target::Object(address)) => (
                    gesta_core::outcome_name(&address.name, &rewrite),
                    serde_json::json!({ "id": address.key, "input": input }),
                ),
                _ => return Ok(()),
            },
            _ => return Ok(()),
        };
        let body = serde_json::to_string(&Message::Outcome { command, payload, outcome })
            .map_err(HostError::corrupt)?;
        conn.exec(
            "INSERT INTO gesta_outbox (target, lane, body, attempts, next_at)
             VALUES (?1, ?2, ?3, 0, ?4)",
            &[self.name.as_str().into(), LOCAL_LANE.into(), body.into(), SqlValue::int(now)],
        )?;
        Ok(())
    }

    /// One saga step (an outcome or a timer), in this transaction: `step` updates the stored
    /// record and says what to send and which timers change. Stamped after `stamp` and the
    /// saga's own clock.
    fn saga_step(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
        stamp: u64,
        step: impl FnOnce(
            &dyn ConsumerKit,
            &str,
            &mut Json,
            u64,
        ) -> Result<gesta_core::Reaction, gesta_core::KitError>,
    ) -> Result<(), HostError> {
        let kit = self.consumer_kit()?;
        self.check_storage(conn)?;
        let mut current = self.load_consumer(conn, kit)?;
        let hlc = current.hlc.max(stamp);
        let before = current.state.clone();
        let reaction = step(kit, &self.address.key, &mut current.state, hlc)?;
        self.dropped_marks(reaction.dropped_marks);
        if current.state == before {
            // Finished, or never started: nothing to record.
            return Ok(());
        }
        conn.exec(
            "UPDATE gesta_meta SET version = ?1, state = ?2, hlc = MAX(hlc, ?3) WHERE id = 1",
            &[
                SqlValue::int(current.version.saturating_add(1)),
                self.encode("state", &current.state)?.into(),
                SqlValue::int(hlc),
            ],
        )?;
        self.enqueue(conn, &reaction.outbox, now)?;
        self.stage_timers(conn, &reaction.timers, now)?;
        self.saga_finished(conn, &before, &current.state, now)
    }

    /// If a saga's step finished it: schedule the job that empties the object once its
    /// retention has passed (at least a retry window and an hour, so no redelivery outlives it).
    pub(super) fn saga_finished(
        &self,
        conn: &dyn SqlConn,
        before: &Json,
        after: &Json,
        now: Millis,
    ) -> Result<(), HostError> {
        if self.address.kind != ObjectKind::Saga
            || SagaRecord::decode(before)?.finished
            || !SagaRecord::decode(after)?.finished
        {
            return Ok(());
        }
        let floor = self.limits.retry_window().saturating_add(HOUR);
        let retention = self.consumer_kit()?.retention().unwrap_or(floor).max(floor);
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = excluded.due_at",
            &[RETIRE_JOB.into(), SqlValue::int(now.saturating_add(retention))],
        )?;
        Ok(())
    }

    /// If a finished saga's retention has passed: drop its tables, so it holds nothing and
    /// reads as never written. Waits another retry window while its outbox still holds rows.
    /// True if the object is now empty.
    fn forget_if_due(&self, conn: &dyn SqlConn, now: Millis) -> Result<bool, HostError> {
        let due = conn.query(
            "SELECT 1 FROM gesta_jobs WHERE name = ?1 AND due_at <= ?2",
            &[RETIRE_JOB.into(), SqlValue::int(now)],
        )?;
        if due.is_empty() {
            return Ok(false);
        }
        if !conn.query("SELECT 1 FROM gesta_outbox LIMIT 1", &[])?.is_empty() {
            conn.exec(
                "UPDATE gesta_jobs SET due_at = ?1 WHERE name = ?2",
                &[SqlValue::int(now.saturating_add(self.limits.retry_window())), RETIRE_JOB.into()],
            )?;
            return Ok(false);
        }
        conn.exec("DELETE FROM gesta_jobs", &[])?;
        let tables = conn.query(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'gesta_%'",
            &[],
        )?;
        for table in &tables {
            let name = Cols::new(table, "table").str(0)?.to_string();
            // Names come from this database; only plain identifiers are interpolated.
            if name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                conn.exec(&format!("DROP TABLE {name}"), &[])?;
            }
        }
        self.invalidate();
        Ok(true)
    }

    /// The local lanes whose head is due, oldest first: timers whose time has come, and saga
    /// steps. Run each with [`Object::run_local`].
    pub fn due_local(&self, conn: &dyn SqlConn, now: Millis) -> Result<Vec<String>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Vec::new());
            }
            self.prepare(conn)?;
            let heads = conn.query(
                "SELECT o.lane FROM gesta_outbox o
                 WHERE o.lane GLOB '~*' AND o.next_at <= ?1
                   AND o.id = (SELECT MIN(i.id) FROM gesta_outbox i WHERE i.lane = o.lane)
                 ORDER BY o.next_at, o.id",
                &[SqlValue::int(now)],
            )?;
            heads.iter().map(|row| Ok(Cols::new(row, "local lane").str(0)?.to_string())).collect()
        })
    }

    /// One local step, in this transaction: the head of local lane `lane`, if it is due.
    ///
    /// - A timer for this object: its command is handled as a delivered one is (its receipt
    ///   dedupes it), and `decide` may refuse it.
    /// - A timer for another object (a policy's): its message moves to the end of the lane to
    ///   its target, due now, behind whatever was staged before it fired.
    ///
    /// The row is deleted in the same transaction. If the step fails, the platform rolls back
    /// and calls [`Object::local_failed`] in a transaction of its own.
    pub fn run_local(
        &self,
        conn: &dyn SqlConn,
        lane: &str,
        now: Millis,
    ) -> Result<Applied<LocalStep>, HostError> {
        self.guard(|| {
            let idle = || Ok(Applied::new(LocalStep::Idle));
            if !lane.starts_with(LOCAL) || !self.exists(conn)? {
                return idle();
            }
            self.prepare(conn)?;
            let sql = if self.pending.borrow().is_some() {
                "SELECT id, target, body, next_at, last_error IS NOT NULL FROM gesta_outbox
                 WHERE lane = ?1 ORDER BY id LIMIT 1"
            } else {
                "SELECT id, target, body, next_at FROM gesta_outbox WHERE lane = ?1
                 ORDER BY id LIMIT 1"
            };
            let rows = conn.query(sql, &[lane.into()])?;
            let Some(row) = rows.first() else { return idle() };
            let cols = Cols::new(row, "local step");
            let due = cols.u64(3)?;
            if due > now {
                return idle();
            }
            if let Some(pending) = self.pending.borrow_mut().as_mut() {
                pending.dispatch(lane, now - due, row.get(4).and_then(SqlValue::as_u64) == Some(0));
            }
            let (id, target) = (cols.i64(0)?, cols.str(1)?.to_string());
            let step = if target != self.name {
                // Inserted before the delete, so it takes an id after every row staged so far.
                conn.exec(
                    "INSERT INTO gesta_outbox (target, lane, body, attempts, next_at)
                     SELECT target, target, body, 0, ?2 FROM gesta_outbox WHERE id = ?1",
                    &[id.into(), SqlValue::int(now)],
                )?;
                conn.exec("DELETE FROM gesta_outbox WHERE id = ?1", &[id.into()])?;
                LocalStep::Moved { target }
            } else {
                let message: Message = cols.decode(2)?;
                conn.exec("DELETE FROM gesta_outbox WHERE id = ?1", &[id.into()])?;
                match (self.address.kind, message) {
                    (ObjectKind::Saga, Message::Timeout { key }) => {
                        self.saga_step(conn, now, 0, |kit, key_, state, hlc| {
                            kit.timeout(key_, state, &key, hlc)
                        })?;
                        LocalStep::Stepped
                    }
                    (ObjectKind::Saga, Message::Outcome { command, payload, outcome }) => {
                        let stamp = match &outcome {
                            Outcome::Accepted { hlc, .. } => *hlc,
                            Outcome::Rejected { .. } => 0,
                        };
                        self.saga_step(conn, now, stamp, |kit, key, state, hlc| {
                            kit.outcome(key, state, &command, &payload, &outcome, hlc)
                        })?;
                        LocalStep::Stepped
                    }
                    (ObjectKind::Aggregate, Message::Command { command, payload, meta }) => {
                        let internal = Ingressing::internal(&payload);
                        let applied = self.handle_parts(conn, &command, internal, &meta, now)?;
                        // Derived ids are never reused by a deterministic `decide`.
                        if let CommandResponse::CommandIdReused { command_id } = applied.value {
                            return Err(HostError::CommandIdReused { command_id });
                        }
                        LocalStep::Handled { command, response: applied.value }
                    }
                    _ => {
                        return Err(HostError::WrongMessage {
                            object: self.name.clone(),
                            message: "this local step",
                        });
                    }
                }
            };
            self.rearm_drain(conn, now)?;
            Ok(Applied { value: step, alarm: self.next_alarm(conn)? })
        })
    }

    /// A local step of `lane` failed with `error` (and rolled back): wait without counting an
    /// attempt if the error says "not yet", back off, or dead-letter the step, as for a
    /// delivery. Returns the dead letter, if it made one.
    pub fn local_failed(
        &self,
        conn: &dyn SqlConn,
        lane: &str,
        error: &HostError,
        now: Millis,
    ) -> Result<Applied<Option<DeadLetter>>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Applied::new(None));
            }
            self.prepare(conn)?;
            let head = conn.query(
                "SELECT id FROM gesta_outbox WHERE lane = ?1 ORDER BY id LIMIT 1",
                &[lane.into()],
            )?;
            let Some(row) = head.first() else { return Ok(Applied::new(None)) };
            let id = Cols::new(row, "local step").i64(0)?;
            let failure = LaneFailure {
                id,
                error: error.to_string(),
                retryable: error.retryable(),
                defer: error.defer(),
                unavailable: false,
                answered: false,
            };
            // A local lane has no breaker: nothing changes that a drain would report.
            let failed = self.fail_row(conn, &failure, false, now, &mut Vec::new())?;
            if let Some(failure) = &failed
                && let Some(pending) = self.pending.borrow_mut().as_mut()
            {
                pending.failed(lane, failure);
            }
            self.rearm_drain(conn, now)?;
            let dead = match failed {
                Some(Failed::Dead(dead)) => Some(dead),
                _ => None,
            };
            Ok(Applied { value: dead, alarm: self.next_alarm(conn)? })
        })
    }

    /// If the prune job is due: delete receipts and finished rewrites past the retention window
    /// (a batch of each at a time), then schedule the job for when the oldest remaining one
    /// expires.
    fn prune_receipts(&self, conn: &dyn SqlConn, now: Millis) -> Result<u64, HostError> {
        let job =
            conn.query("SELECT due_at FROM gesta_jobs WHERE name = ?1", &[PRUNE_JOB.into()])?;
        let Some(row) = job.first() else { return Ok(0) };
        if Cols::new(row, "prune job").u64(0)? > now {
            return Ok(0);
        }
        let retention = self.limits.retention();
        let expired = [SqlValue::int(now.saturating_sub(retention)), SqlValue::int(PRUNE_BATCH)];
        let deleted = match self.has(conn, TableGroup::Log)? {
            true => conn.query(
                "DELETE FROM gesta_receipts WHERE command_id IN (
                     SELECT command_id FROM gesta_receipts WHERE at <= ?1 ORDER BY at LIMIT ?2
                 ) RETURNING command_id",
                &expired,
            )?,
            false => Vec::new(),
        };
        if self.has(conn, TableGroup::Rewrites)? {
            self.change_in(
                conn,
                TableGroup::Rewrites,
                "DELETE FROM gesta_rewrites WHERE id IN (
                     SELECT id FROM gesta_rewrites WHERE finished <= ?1 ORDER BY finished LIMIT ?2
                 )",
                &expired,
            )?;
        }
        if self.has(conn, TableGroup::Heard)? {
            self.change_in(
                conn,
                TableGroup::Heard,
                "DELETE FROM gesta_rewritten_at WHERE rowid IN (
                     SELECT rowid FROM gesta_rewritten_at WHERE at <= ?1 ORDER BY at LIMIT ?2
                 )",
                &expired,
            )?;
            self.prune_recalls(conn)?;
        }
        // One `MIN` per subquery: each is an index seek or a small table's scan. Only the tables
        // the object holds.
        let mut oldest = Vec::new();
        for (group, subquery) in [
            (TableGroup::Log, "SELECT MIN(at) AS at FROM gesta_receipts"),
            (TableGroup::Rewrites, "SELECT MIN(finished) AS at FROM gesta_rewrites"),
            (TableGroup::Heard, "SELECT MIN(at) AS at FROM gesta_rewritten_at"),
        ] {
            if self.has(conn, group)? {
                oldest.push(subquery);
            }
        }
        let oldest = match oldest.is_empty() {
            true => Vec::new(),
            false => {
                conn.query(&format!("SELECT MIN(at) FROM ({})", oldest.join(" UNION ALL ")), &[])?
            }
        };
        match oldest.first().and_then(|row| row.first()) {
            None | Some(SqlValue::Null) => {
                conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[PRUNE_JOB.into()])?;
            }
            Some(value) => {
                let at = value.as_u64().ok_or_else(|| HostError::corrupt("receipt at"))?;
                conn.exec(
                    "UPDATE gesta_jobs SET due_at = ?1 WHERE name = ?2",
                    &[SqlValue::int(at.saturating_add(retention).max(now)), PRUNE_JOB.into()],
                )?;
            }
        }
        Ok(deleted.len() as u64)
    }

    // -----------------------------------------------------------------------------------------
    // Archive
    // -----------------------------------------------------------------------------------------

    /// The log this object archives: an aggregate's events or a view's inbox (policies keep none).
    fn log(&self) -> Option<Log> {
        match self.address.kind {
            ObjectKind::Aggregate => Some(Log::Events),
            // A split view's key holds no event: its partitions do.
            ObjectKind::View if self.root_of().is_some() => None,
            ObjectKind::View | ObjectKind::Part => Some(Log::Inbox),
            ObjectKind::Policy
            | ObjectKind::Saga
            | ObjectKind::Directory
            | ObjectKind::Run
            | ObjectKind::Key
            | ObjectKind::Projection
            | ObjectKind::Relay => None,
        }
    }

    /// The oldest local rows that may be archived now, as (first, last) positions: past the
    /// [`Limits::archive_keep`] newest, once there is a whole segment of them (or any, above
    /// [`Limits::soft_mark`]). `None` if the model has no archive or nothing is due.
    fn archive_range(&self, conn: &dyn SqlConn, log: Log) -> Result<Option<(u64, u64)>, HostError> {
        if self.model.archive().is_none() {
            return Ok(None);
        }
        let (table, position) = (log.table(), log.position());
        // Two subqueries, not `MIN(..), MAX(..)` in one: SQLite answers a lone MIN or MAX with
        // one seek of the key, but scans the whole table for the pair, and this runs per write.
        let rows = conn.query(
            &format!(
                "SELECT (SELECT MIN({position}) FROM {table}), (SELECT MAX({position}) FROM {table})"
            ),
            &[],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "log range");
        let (SqlValue::Integer(_), SqlValue::Integer(_)) = (cols.get(0)?, cols.get(1)?) else {
            return Ok(None);
        };
        let (min, max) = (cols.u64(0)?, cols.u64(1)?);
        // A rewrite running over local rows may change any row past its cursor: a segment
        // planned from one could not be rebuilt to the bytes it recorded.
        let max = match self.rewrite_passed(conn)? {
            Some(passed) if passed < min => return Ok(None),
            Some(passed) => max.min(passed),
            None => max,
        };
        let pressed = conn.database_size()? >= self.limits.soft_mark();
        // Above the soft mark the kept tail goes too: it only spares reads a trip to the
        // archive, and a tail too large for the budget would otherwise fill the object for good.
        let keep = if pressed { 0 } else { self.limits.archive_keep };
        let spare = (max.saturating_sub(min) + 1).saturating_sub(keep);
        if spare == 0 || (spare < self.limits.segment_rows && !pressed) {
            return Ok(None);
        }
        Ok(Some((min, min + spare.min(self.limits.segment_rows.max(1)) - 1)))
    }

    /// After a write: schedule the archive job now if archiving is due. Returns whether it did.
    pub(super) fn schedule_archive(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<bool, HostError> {
        let Some(log) = self.log() else { return Ok(false) };
        if self.archive_range(conn, log)?.is_none() {
            return Ok(false);
        }
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = MIN(due_at, excluded.due_at)",
            &[ARCHIVE_JOB.into(), SqlValue::int(now)],
        )?;
        Ok(true)
    }

    fn segment_from_row(row: &Row) -> Result<SegmentRef, HostError> {
        let cols = Cols::new(row, "segment");
        Ok(SegmentRef {
            log: Log::parse(cols.str(0)?).ok_or_else(|| HostError::corrupt("segment log"))?,
            first: cols.u64(1)?,
            last: cols.u64(2)?,
            count: cols.u64(3)?,
            key: cols.str(4)?.to_string(),
            sha256: cols.str(5)?.to_string(),
            bytes: cols.u64(6)?,
        })
    }

    fn pending_segment(
        &self,
        conn: &dyn SqlConn,
        log: Log,
    ) -> Result<Option<SegmentRef>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Archive,
            "SELECT log, first, last, count, key, sha256, bytes FROM gesta_segments
             WHERE log = ?1 AND sealed = 0 ORDER BY first LIMIT 1",
            &[log.as_str().into()],
        )?;
        rows.first().map(Self::segment_from_row).transpose()
    }

    /// Log rows `first..=last` as stored, for a segment.
    fn log_rows(
        &self,
        conn: &dyn SqlConn,
        log: Log,
        first: u64,
        last: u64,
    ) -> Result<Vec<Row>, HostError> {
        let (columns, table, position) = (log.columns(), log.table(), log.position());
        Ok(conn.query(
            &format!(
                "SELECT {columns} FROM {table} WHERE {position} BETWEEN ?1 AND ?2 ORDER BY {position}"
            ),
            &[SqlValue::int(first), SqlValue::int(last)],
        )?)
    }

    /// The last position of the page of `log` after `after`: at most `rows` rows and
    /// [`Limits::segment_bytes`] bytes, but at least one row. `None` if nothing follows `after`.
    /// Sizes are read first, so the rows past the cut are never loaded.
    fn page_end(
        &self,
        conn: &dyn SqlConn,
        log: Log,
        after: u64,
        rows: u64,
    ) -> Result<Option<u64>, HostError> {
        let (table, position, body) = (log.table(), log.position(), log.body());
        let sizes = conn.query(
            &format!(
                "SELECT {position}, length({body}) FROM {table}
                 WHERE {position} > ?1 ORDER BY {position} LIMIT ?2"
            ),
            &[SqlValue::int(after), SqlValue::int(rows.max(1))],
        )?;
        let (mut last, mut bytes) = (None, 0usize);
        for row in &sizes {
            let cols = Cols::new(row, "log size");
            bytes = bytes.saturating_add(usize::try_from(cols.u64(1)?).unwrap_or(usize::MAX));
            if last.is_some() && bytes > self.limits.segment_bytes {
                break;
            }
            last = Some(cols.u64(0)?);
        }
        Ok(last)
    }

    /// Archiving, step 1 of 3, when the archive job is due: record the next segment as pending
    /// and return it, for the platform to write to the archive (step 2). A segment left pending
    /// by an earlier attempt is returned again, byte for byte. Then [`Object::seal_segment`]
    /// (step 3) or, if the write failed, [`Object::archive_failed`].
    pub fn plan_archive(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<Applied<Option<SegmentPlan>>, HostError> {
        self.guard(|| {
            let none = || Ok(Applied::new(None));
            let Some(log) = self.log().filter(|_| self.model.archive().is_some()) else {
                return none();
            };
            if !self.exists(conn)? {
                return none();
            }
            self.prepare(conn)?;
            let job =
                conn.query("SELECT due_at FROM gesta_jobs WHERE name = ?1", &[ARCHIVE_JOB.into()])?;
            match job.first() {
                Some(row) if Cols::new(row, "archive job").u64(0)? <= now => {}
                _ => return none(),
            }
            self.job_step(Job::Archive, JobOutcome::Succeeded);
            if let Some(segment) = self.pending_segment(conn, log)? {
                let rows = self.log_rows(conn, log, segment.first, segment.last)?;
                let bytes = archive::encode(&self.name, log, &rows)?;
                if archive::sha256_hex(&bytes) != segment.sha256 {
                    let problem = format!("pending segment {} changed", segment.key);
                    return Err(HostError::corrupt(problem));
                }
                return Ok(Applied::new(Some(SegmentPlan { segment, bytes })));
            }
            let Some((first, upto)) = self.archive_range(conn, log)? else {
                self.job_idle();
                conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[ARCHIVE_JOB.into()])?;
                return Ok(Applied { value: None, alarm: self.next_alarm(conn)? });
            };
            let Some(last) = self.page_end(conn, log, first - 1, upto - first + 1)? else {
                self.job_idle();
                return none();
            };
            let rows = self.log_rows(conn, log, first, last)?;
            let bytes = archive::encode(&self.name, log, &rows)?;
            let segment = SegmentRef {
                log,
                first,
                last,
                count: rows.len() as u64,
                key: archive::segment_key(self.model.name(), &self.name, log, first, last),
                sha256: archive::sha256_hex(&bytes),
                bytes: bytes.len() as u64,
            };
            self.ensure(conn, TableGroup::Archive)?;
            conn.exec(
                "INSERT INTO gesta_segments (log, first, last, count, key, sha256, bytes, sealed)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0)",
                &[
                    log.as_str().into(),
                    SqlValue::int(first),
                    SqlValue::int(last),
                    SqlValue::int(segment.count),
                    segment.key.as_str().into(),
                    segment.sha256.as_str().into(),
                    SqlValue::int(segment.bytes),
                ],
            )?;
            if log == Log::Inbox {
                self.index_sources(conn, first, &rows)?;
            }
            Ok(Applied::new(Some(SegmentPlan { segment, bytes })))
        })
    }

    /// Record the sources an inbox segment holds, each with its lowest and highest seq, so a
    /// rewrite of one source reads only the segments that may hold its events.
    fn index_sources(&self, conn: &dyn SqlConn, first: u64, rows: &[Row]) -> Result<(), HostError> {
        let mut held: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
        for row in rows {
            let cols = Cols::new(row, "inbox");
            let seq = cols.u64(2)?;
            let (low, high) = held.entry(cols.str(1)?).or_insert((seq, seq));
            (*low, *high) = ((*low).min(seq), (*high).max(seq));
        }
        for (source, (low, high)) in held {
            self.ensure(conn, TableGroup::Archive)?;
            conn.exec(
                "INSERT INTO gesta_segment_sources (log, first, source, low, high)
                 VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT DO NOTHING",
                &[
                    Log::Inbox.as_str().into(),
                    SqlValue::int(first),
                    source.into(),
                    SqlValue::int(low),
                    SqlValue::int(high),
                ],
            )?;
        }
        Ok(())
    }

    /// Archiving, step 3 of 3: `segment` is in the archive. Mark it sealed and delete its rows,
    /// and keep the job due if there is more to archive. Repeating it does nothing.
    pub fn seal_segment(
        &self,
        conn: &dyn SqlConn,
        segment: &SegmentRef,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            if self.pending_segment(conn, segment.log)?.as_ref() != Some(segment) {
                return Ok(Applied::new(()));
            }
            self.job_step(Job::Archive, JobOutcome::Succeeded);
            self.job_items(segment.count);
            let (table, position) = (segment.log.table(), segment.log.position());
            conn.exec(
                &format!("DELETE FROM {table} WHERE {position} BETWEEN ?1 AND ?2"),
                &[SqlValue::int(segment.first), SqlValue::int(segment.last)],
            )?;
            self.change_in(
                conn,
                TableGroup::Archive,
                "UPDATE gesta_segments SET sealed = 1 WHERE log = ?1 AND first = ?2",
                &[segment.log.as_str().into(), SqlValue::int(segment.first)],
            )?;
            if !self.schedule_archive(conn, now)? {
                conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[ARCHIVE_JOB.into()])?;
            }
            self.wake_compaction(conn, now)?;
            Ok(Applied { value: (), alarm: self.next_alarm(conn)? })
        })
    }

    /// Archiving, step 2 failed (the write may or may not have happened): try again later.
    pub fn archive_failed(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            conn.exec(
                "UPDATE gesta_jobs SET due_at = ?1 WHERE name = ?2",
                &[SqlValue::int(now.saturating_add(ARCHIVE_RETRY)), ARCHIVE_JOB.into()],
            )?;
            Ok(Applied { value: (), alarm: self.next_alarm(conn)? })
        })
    }

    /// The segments this object has sealed into the archive, oldest first.
    pub fn segments(&self, conn: &dyn SqlConn) -> Result<Vec<SegmentRef>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Vec::new());
            }
            self.prepare(conn)?;
            let rows = self.query_in(
                conn,
                TableGroup::Archive,
                "SELECT log, first, last, count, key, sha256, bytes FROM gesta_segments
                 WHERE sealed = 1 ORDER BY log, first",
                &[],
            )?;
            rows.iter().map(Self::segment_from_row).collect()
        })
    }

    /// One page of this object's history after position `after` (an aggregate's events by
    /// `seq`, a view's inbox by version), as stored (not upcast), at most `limit` entries: from
    /// local storage, or the archived segment holding the next entry, to fetch and read with
    /// [`Object::read_segment`]. Policies have no history.
    pub fn history_page(
        &self,
        conn: &dyn SqlConn,
        after: u64,
        limit: usize,
    ) -> Result<HistoryPage, HostError> {
        self.guard(|| {
            let Some(log) = self.log() else { return Ok(HistoryPage::Local(Vec::new())) };
            if !self.exists(conn)? {
                return Ok(HistoryPage::Local(Vec::new()));
            }
            self.prepare(conn)?;
            let next = after.saturating_add(1);
            // A delete left nothing at or below the floor: each position reads as dropped.
            let floor = self.floor(conn)?;
            if log == Log::Events && after < floor {
                let own = self.stream()?;
                let last = floor.min(after.saturating_add(limit.max(1) as u64));
                let entries = (next..=last).map(|seq| HistoryEntry {
                    position: seq,
                    source: own.clone(),
                    event: deleted_event(seq),
                });
                return Ok(HistoryPage::Local(entries.collect()));
            }
            let sealed = self.query_in(
                conn,
                TableGroup::Archive,
                HISTORY_SEGMENT,
                &[log.as_str().into(), SqlValue::int(next)],
            )?;
            if let Some(row) = sealed.first() {
                return Ok(HistoryPage::Archived(Self::segment_from_row(row)?));
            }
            let Some(last) = self.page_end(conn, log, after, limit as u64)? else {
                return Ok(HistoryPage::Local(Vec::new()));
            };
            let rows = self.log_rows(conn, log, next, last)?;
            let own = self.stream().ok();
            let entries = rows
                .iter()
                .map(|row| match (log, &own) {
                    (Log::Events, Some(own)) => event_from_row(row).map(|event| HistoryEntry {
                        position: event.seq,
                        source: own.clone(),
                        event,
                    }),
                    (Log::Events, None) => Err(HostError::corrupt("events without a stream")),
                    (Log::Inbox, _) => inbox_entry(row),
                })
                .collect::<Result<Vec<_>, _>>()?;
            if entries.first().is_some_and(|entry| entry.position != next) {
                return Err(HostError::corrupt(format!("{} has no entry {next}", log.as_str())));
            }
            Ok(HistoryPage::Local(entries))
        })
    }

    /// Read a segment fetched for [`HistoryPage::Archived`] (`None`: the archive has nothing at
    /// its key): verify it, and return its entries after `after`, at most `limit`. A missing or
    /// mismatched segment is an error ([`HostError::Archive`], retried): history is never skipped.
    pub fn read_segment(
        &self,
        segment: &SegmentRef,
        bytes: Option<&[u8]>,
        after: u64,
        limit: usize,
    ) -> Result<Vec<HistoryEntry>, HostError> {
        let bytes = bytes.ok_or_else(|| {
            HostError::Archive(format!("segment {} is missing from the archive", segment.key))
        })?;
        let own = self.stream().ok();
        let entries = archive::decode(&self.name, own.as_ref(), segment, bytes)?;
        Ok(entries.into_iter().filter(|e| e.position > after).take(limit).collect())
    }

    /// Refuse to refold inline (with [`HostError::Refolding`]) when the history is archived or
    /// longer than a page: the platform then calls [`Object::schedule_refold`], and the refold
    /// runs in the background, a page per step. Commands, deliveries and reads wait for it.
    ///
    /// Only what the fold reads counts: the log after `start` ([`Object::fold_start`]).
    fn refold_inline(
        &self,
        conn: &dyn SqlConn,
        log: Log,
        start: u64,
        meta: &Meta,
    ) -> Result<(), HostError> {
        let (table, position, body) = (log.table(), log.position(), log.body());
        let segments = self.segments_after(conn, log, start)?;
        let staged = self.sum_in(
            conn,
            TableGroup::Refold,
            "(SELECT COALESCE(MAX(through), 0) FROM gesta_refold)",
        )?;
        let rows = conn.query(
            &format!(
                "SELECT (SELECT COUNT(*) FROM {table} WHERE {position} > ?1),
                        (SELECT COALESCE(SUM(length({body})), 0) FROM {table}
                         WHERE {position} > ?1),
                        {staged}"
            ),
            &[SqlValue::int(start)],
        )?;
        let row = rows.first().ok_or_else(|| HostError::corrupt("refold size"))?;
        let cols = Cols::new(row, "refold size");
        let (count, bytes) = (cols.u64(0)?, cols.u64(1)?);
        let small = count <= self.limits.segment_rows
            && usize::try_from(bytes).is_ok_and(|bytes| bytes <= self.limits.segment_bytes);
        if segments == 0 && small {
            // Anything a background refold left behind (say, before a rollback) is moot now.
            if self.has(conn, TableGroup::Refold)? {
                conn.exec("DELETE FROM gesta_refold", &[])?;
            }
            conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[REFOLD_JOB.into()])?;
            return Ok(());
        }
        Err(HostError::Refolding { through: cols.u64(2)?, of: meta.version })
    }

    /// After an operation failed with [`HostError::Refolding`] (and rolled back): schedule the
    /// background refold, in a transaction of its own. Does nothing if no refold is needed.
    pub fn schedule_refold(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        if let Some(pending) = self.pending.borrow_mut().as_mut() {
            pending.refold = true;
        }
        self.guard(|| {
            if self.log().is_none() || !self.exists(conn)? {
                return Ok(Applied::new(()));
            }
            self.prepare(conn)?;
            if self.load(conn)?.state_rev == self.state_rev()? {
                return Ok(Applied::new(()));
            }
            // A job already there keeps its time: requests must not pull a refold that backed off
            // (an archive outage) back to now.
            conn.exec(
                "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2) ON CONFLICT (name) DO NOTHING",
                &[REFOLD_JOB.into(), SqlValue::int(now)],
            )?;
            Ok(Applied { value: (), alarm: self.next_alarm(conn)? })
        })
    }

    /// One step of a background refold, when its job is due: fold the next page of history
    /// (local, or the archived segment `fetched` for an earlier [`RefoldStep::Fetch`]) into a
    /// staged state, saved with the position it reached; or, past the last entry, swap the
    /// staged state in. Each step is one transaction, so a crash between steps loses nothing.
    pub fn refold(
        &self,
        conn: &dyn SqlConn,
        fetched: Option<(&SegmentRef, Option<&[u8]>)>,
        now: Millis,
    ) -> Result<Applied<RefoldStep>, HostError> {
        self.guard(|| {
            let idle = || Ok(Applied::new(RefoldStep::Idle));
            if self.log().is_none() || !self.exists(conn)? {
                return idle();
            }
            self.prepare(conn)?;
            let job =
                conn.query("SELECT due_at FROM gesta_jobs WHERE name = ?1", &[REFOLD_JOB.into()])?;
            match job.first() {
                Some(row) if Cols::new(row, "refold job").u64(0)? <= now => {}
                _ => return idle(),
            }
            self.job_step(Job::Refold, JobOutcome::Succeeded);
            let target = self.state_rev()?;
            let meta = self.load(conn)?;
            if meta.state_rev == target {
                return self.finish_refold(conn);
            }
            let staged = match self.has(conn, TableGroup::Refold)? {
                true => {
                    conn.query("SELECT rev, through, state FROM gesta_refold WHERE id = 1", &[])?
                }
                false => Vec::new(),
            };
            let (mut state, through) = match staged.first() {
                Some(row) if Cols::new(row, "refold").u64(0)? == u64::from(target) => {
                    let cols = Cols::new(row, "refold");
                    (cols.json(2)?, cols.u64(1)?)
                }
                // None yet, or staged for another revision (a deploy during the refold).
                _ => (self.initial_state()?, self.fold_start(conn)?),
            };
            let entries = match fetched {
                Some((segment, bytes))
                    if (segment.first..=segment.last).contains(&(through + 1)) =>
                {
                    self.read_segment(segment, bytes, through, usize::MAX)?
                }
                // A segment for another position (a stale fetch): read on from where we are.
                Some(_) => return Ok(Applied::new(RefoldStep::More)),
                None => {
                    match self.history_page(conn, through, self.limits.segment_rows as usize)? {
                        HistoryPage::Local(entries) => entries,
                        HistoryPage::Archived(segment) => {
                            return Ok(Applied::new(RefoldStep::Fetch(segment)));
                        }
                    }
                }
            };
            let Some(last) = entries.last().map(|entry| entry.position) else {
                if through != meta.version {
                    let problem =
                        format!("refold reached {through}, history ends at {}", meta.version);
                    return Err(HostError::corrupt(problem));
                }
                conn.exec(
                    "UPDATE gesta_meta SET state = ?1, state_rev = ?2 WHERE id = 1",
                    &[self.encode("state", &state)?.into(), target.into()],
                )?;
                return self.finish_refold(conn);
            };
            self.job_items(entries.len() as u64);
            match self.address.kind {
                ObjectKind::Aggregate => {
                    let events: Vec<StoredEvent> = entries.into_iter().map(|e| e.event).collect();
                    state = self.aggregate_kit()?.fold(state, &events)?;
                }
                ObjectKind::View | ObjectKind::Part | ObjectKind::Policy => {
                    let kit = self.consumer_kit()?;
                    for entry in &entries {
                        kit.apply(
                            self.consumer_key(),
                            &mut state,
                            &entry.source,
                            &entry.event,
                            &[],
                        )?;
                    }
                }
                // Sagas and framework objects keep no log, and never refold.
                ObjectKind::Saga
                | ObjectKind::Directory
                | ObjectKind::Run
                | ObjectKind::Key
                | ObjectKind::Projection
                | ObjectKind::Relay => {}
            }
            self.ensure(conn, TableGroup::Refold)?;
            conn.exec(
                "INSERT INTO gesta_refold (id, rev, through, state) VALUES (1, ?1, ?2, ?3)
                 ON CONFLICT (id) DO UPDATE SET rev = excluded.rev, through = excluded.through,
                     state = excluded.state",
                &[target.into(), SqlValue::int(last), self.encode("state", &state)?.into()],
            )?;
            Ok(Applied::new(RefoldStep::More))
        })
    }

    /// A refold step failed (an archived page could not be read): try again later.
    pub fn refold_failed(&self, conn: &dyn SqlConn, now: Millis) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            conn.exec(
                "UPDATE gesta_jobs SET due_at = ?1 WHERE name = ?2",
                &[SqlValue::int(now.saturating_add(ARCHIVE_RETRY)), REFOLD_JOB.into()],
            )?;
            Ok(Applied { value: (), alarm: self.next_alarm(conn)? })
        })
    }

    fn finish_refold(&self, conn: &dyn SqlConn) -> Result<Applied<RefoldStep>, HostError> {
        if self.has(conn, TableGroup::Refold)? {
            conn.exec("DELETE FROM gesta_refold", &[])?;
        }
        conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[REFOLD_JOB.into()])?;
        Ok(Applied { value: RefoldStep::Done, alarm: self.next_alarm(conn)? })
    }

    /// Whether the object has work left: messages to deliver or local steps to run (timers not
    /// yet fired aside), or a job other than draining and receipt pruning (archiving,
    /// refolding).
    pub fn busy(&self, conn: &dyn SqlConn) -> Result<bool, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(false);
            }
            // A timer waiting for its time is no work left: nothing can make it come sooner.
            let rows = conn.query(
                "SELECT EXISTS (SELECT 1 FROM gesta_outbox
                                WHERE lane NOT LIKE '~timer:%' OR attempts > 0)
                     OR EXISTS (SELECT 1 FROM gesta_jobs WHERE name NOT IN (?1, ?2, ?3))",
                &[PRUNE_JOB.into(), DRAIN_JOB.into(), RETIRE_JOB.into()],
            )?;
            let row = rows.first().ok_or_else(|| HostError::corrupt("busy"))?;
            Ok(Cols::new(row, "busy").u64(0)? == 1)
        })
    }

    // -----------------------------------------------------------------------------------------
    // Reads
    // -----------------------------------------------------------------------------------------

    /// Current state. An object that was never written reads as its initial state, version 0,
    /// and is not created.
    pub fn read(&self, conn: &dyn SqlConn) -> Result<Snapshot, HostError> {
        self.guard(|| {
            if matches!(
                self.address.kind,
                ObjectKind::Directory | ObjectKind::Run | ObjectKind::Key | ObjectKind::Projection
            ) {
                return self.read_framework(conn);
            }
            if !self.exists(conn)? {
                return self.snapshot(Snapshot::new(0, self.initial_state()?));
            }
            self.prepare(conn)?;
            let current = match self.address.kind {
                ObjectKind::Aggregate => self.load_aggregate(conn, self.aggregate_kit()?)?,
                _ => self.load_consumer(conn, self.consumer_kit()?)?,
            };
            let snapshot = Snapshot {
                merging: self.merging(conn)?,
                ..Snapshot::new(current.version, current.state)
            };
            self.snapshot(snapshot)
        })
    }

    /// Whether this view key has applied everything `token` says it was sent. True for keys the
    /// token never reached, and for objects that are not views. Never true for an overflowed
    /// token ([`Token::overflowed`]), which cannot say what was sent: platforms answer a read
    /// after one at once, not caught up, rather than wait for what cannot happen.
    pub fn caught_up(&self, conn: &dyn SqlConn, token: &Token) -> Result<bool, HostError> {
        self.guard(|| {
            if token.overflowed() {
                return Ok(false);
            }
            // A partition answers for the sources that hash to it.
            let key = self.address.viewed();
            let mut marks = token.marks_for(&key);
            let mut rewrites = token.rewrites_for(&key);
            if let Some((part, parts)) = self.part_of() {
                marks.retain(|(source, _)| partition_of(source, parts) == part);
                rewrites.retain(|(source, _)| partition_of(source, parts) == part);
            }
            if marks.is_empty() && rewrites.is_empty() {
                return Ok(true);
            }
            if !self.exists(conn)? {
                return Ok(false);
            }
            // A view key that heard of no rewrite has covered none.
            if !rewrites.is_empty() && !self.has(conn, TableGroup::Heard)? {
                return Ok(false);
            }
            for (source, rewrite) in rewrites {
                let covered = self.query_in(
                    conn,
                    TableGroup::Heard,
                    "SELECT 1 FROM gesta_rewritten_at WHERE source = ?1 AND rewrite = ?2",
                    &[source.to_string().into(), rewrite.into()],
                )?;
                if covered.is_empty() {
                    return Ok(false);
                }
            }
            for (source, seq) in marks {
                let rows = conn.query(
                    "SELECT seq FROM gesta_checkpoints WHERE source = ?1",
                    &[source.to_string().into()],
                )?;
                let applied = match rows.first() {
                    Some(row) => Cols::new(row, "checkpoint").u64(0)?,
                    None => 0,
                };
                if applied < seq {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }

    /// Events of this aggregate with `seq > after`, oldest first.
    pub fn events(
        &self,
        conn: &dyn SqlConn,
        after: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, HostError> {
        self.guard(|| {
            self.aggregate_kit()?;
            if !self.exists(conn)? {
                return Ok(Vec::new());
            }
            let rows = conn.query(
                "SELECT seq, kind, rev, payload, command_id, correlation_id, at, hlc, decision
                 FROM gesta_events WHERE seq > ?1 ORDER BY seq LIMIT ?2",
                &[SqlValue::int(after), SqlValue::int(limit as u64)],
            )?;
            rows.iter().map(event_from_row).collect()
        })
    }

    /// Messages given up on, oldest first.
    pub fn dead_letters(&self, conn: &dyn SqlConn) -> Result<Vec<DeadLetter>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Vec::new());
            }
            let rows = conn
                .query("SELECT target, body, attempts, error FROM gesta_dead ORDER BY id", &[])?;
            rows.iter()
                .map(|row| {
                    let cols = Cols::new(row, "dead letter");
                    Ok(DeadLetter {
                        target: cols.str(0)?.to_string(),
                        message: cols.json(1)?,
                        attempts: u32::try_from(cols.u64(2)?).unwrap_or(u32::MAX),
                        error: cols.str(3)?.to_string(),
                    })
                })
                .collect()
        })
    }

    /// Number of messages waiting in this object's outbox.
    pub fn pending(&self, conn: &dyn SqlConn) -> Result<u64, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(0);
            }
            let rows = conn.query("SELECT COUNT(*) FROM gesta_outbox", &[])?;
            let row = rows.first().ok_or_else(|| HostError::corrupt("outbox count"))?;
            Cols::new(row, "outbox count").u64(0)
        })
    }

    /// Messages waiting in the outbox, by lane: a delivery's is its target's name, a timer's
    /// `~timer:{key}`.
    pub fn lanes(&self, conn: &dyn SqlConn) -> Result<Vec<(String, u64)>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Vec::new());
            }
            let rows = conn.query(
                "SELECT lane, COUNT(*) FROM gesta_outbox GROUP BY lane ORDER BY lane",
                &[],
            )?;
            rows.iter()
                .map(|row| {
                    let cols = Cols::new(row, "lane");
                    Ok((cols.str(0)?.to_string(), cols.u64(1)?))
                })
                .collect()
        })
    }

    // -----------------------------------------------------------------------------------------
    // Internals
    // -----------------------------------------------------------------------------------------

    fn guard<T>(&self, f: impl FnOnce() -> Result<T, HostError>) -> Result<T, HostError> {
        let result = f();
        if result.is_err() {
            // The platform rolls back: tables created in this transaction may be gone.
            self.ready.set(false);
        }
        result
    }

    fn aggregate_kit(&self) -> Result<&dyn AggregateKit, HostError> {
        (self.address.kind == ObjectKind::Aggregate)
            .then(|| self.model.aggregate(&self.address.name))
            .flatten()
            .ok_or_else(|| HostError::UnknownObject(self.name.clone()))
    }

    fn consumer_kit(&self) -> Result<&dyn ConsumerKit, HostError> {
        self.model
            .consumer(self.address.kind, &self.address.name)
            .ok_or_else(|| HostError::UnknownObject(self.name.clone()))
    }

    /// The key a consumer's functions are given: a partition's is its view key's.
    fn consumer_key(&self) -> &str {
        match self.address.kind {
            ObjectKind::Part => self.address.key.split_once('/').map_or("", |(_, key)| key),
            _ => &self.address.key,
        }
    }

    fn stream(&self) -> Result<StreamId, HostError> {
        self.address.stream().ok_or_else(|| HostError::UnknownObject(self.name.clone()))
    }

    fn initial_state(&self) -> Result<Json, HostError> {
        Ok(match self.address.kind {
            ObjectKind::Aggregate => self.aggregate_kit()?.initial()?,
            ObjectKind::View if self.root_of().is_some() => self.combined(&BTreeMap::new())?,
            ObjectKind::View | ObjectKind::Part | ObjectKind::Policy | ObjectKind::Saga => {
                self.consumer_kit()?.initial(self.consumer_key())?
            }
            ObjectKind::Directory => serde_json::json!({ "split": false }),
            ObjectKind::Run | ObjectKind::Key | ObjectKind::Projection | ObjectKind::Relay => {
                Json::Null
            }
        })
    }

    fn state_rev(&self) -> Result<u32, HostError> {
        Ok(match self.address.kind {
            ObjectKind::Aggregate => self.aggregate_kit()?.state_rev(),
            ObjectKind::View | ObjectKind::Part | ObjectKind::Policy | ObjectKind::Saga => {
                self.consumer_kit()?.rev()
            }
            ObjectKind::Directory
            | ObjectKind::Run
            | ObjectKind::Key
            | ObjectKind::Projection
            | ObjectKind::Relay => 0,
        })
    }

    fn encode(&self, what: &str, value: &Json) -> Result<String, HostError> {
        let text = serde_json::to_string(value).map_err(HostError::corrupt)?;
        ingress::check_stored(&self.name, what, &text, value)?;
        if text.len() > self.limits.max_value_bytes {
            return Err(HostError::TooLarge {
                what: format!("{} {what}", self.name),
                bytes: text.len(),
                limit: self.limits.max_value_bytes,
            });
        }
        Ok(text)
    }

    /// Whether this object's storage was ever initialised (reads must not create it).
    fn exists(&self, conn: &dyn SqlConn) -> Result<bool, HostError> {
        if self.ready.get() {
            return Ok(true);
        }
        let rows = conn.query(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'gesta_meta'",
            &[],
        )?;
        Ok(!rows.is_empty())
    }

    /// Create the kind's eager groups and the identity row on first touch, and the tables a
    /// present group lacks (a table a later version added to it); check identity afterwards.
    /// After a missing table, create every table.
    fn prepare(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        if self.ready.get() {
            return Ok(());
        }
        let (eager, _) = schema::groups(self.address.kind);
        let heal = self.heal.get();
        let create = match heal {
            Some(_) => TableGroups::all(),
            None => eager.union(self.stored_groups(conn)?),
        };
        for (group, statement) in STATEMENTS {
            if create.has(*group) {
                conn.exec(statement, &[])?;
            }
        }
        // Before the upgrades: one may create a group of its own ([`Object::ensure`]).
        self.present.set(Some(create));
        let rows =
            conn.query("SELECT schema, model, kind, name, key FROM gesta_meta WHERE id = 1", &[])?;
        match rows.first() {
            None => {
                conn.exec(
                    "INSERT INTO gesta_meta (id, schema, model, kind, name, key, version, state, state_rev)
                     VALUES (1, ?1, ?2, ?3, ?4, ?5, 0, ?6, ?7)",
                    &[
                        SCHEMA_VERSION.into(),
                        self.model.name().into(),
                        self.address.kind.tag().into(),
                        self.address.name.as_str().into(),
                        self.address.key.as_str().into(),
                        self.encode("state", &self.initial_state()?)?.into(),
                        self.state_rev()?.into(),
                    ],
                )?;
            }
            Some(row) => {
                let cols = Cols::new(row, "meta");
                let schema = u32::try_from(cols.u64(0)?).unwrap_or(u32::MAX);
                if schema > SCHEMA_VERSION {
                    return Err(HostError::SchemaTooNew {
                        found: schema,
                        supported: SCHEMA_VERSION,
                    });
                }
                let found =
                    format!("{}.{}:{}/{}", cols.str(1)?, cols.str(2)?, cols.str(3)?, cols.str(4)?);
                if found != self.name {
                    return Err(HostError::Identity { expected: self.name.clone(), found });
                }
                if schema < SCHEMA_VERSION {
                    for statement in schema::upgrades(schema, create) {
                        conn.exec(statement, &[])?;
                    }
                    if schema < 4 {
                        self.mark_routes_live(conn)?;
                    }
                    conn.exec(
                        "UPDATE gesta_meta SET schema = ?1 WHERE id = 1",
                        &[SCHEMA_VERSION.into()],
                    )?;
                }
            }
        }
        for (group, statement) in INDEXES {
            if create.has(*group) {
                conn.exec(statement, &[])?;
            }
        }
        self.check_split(conn)?;
        if let Some(table) = heal {
            self.heal.set(None);
            self.healed.set(Some(table));
        }
        self.ready.set(true);
        Ok(())
    }

    /// The groups whose tables the database holds, read from `sqlite_master`: no write.
    fn stored_groups(&self, conn: &dyn SqlConn) -> Result<TableGroups, HostError> {
        let rows = conn.query(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'gesta_%'",
            &[],
        )?;
        rows.iter().try_fold(TableGroups::NONE, |groups, row| {
            let table = Cols::new(row, "table").str(0)?;
            Ok(TableGroup::of_table(table).map_or(groups, |group| groups.with(group)))
        })
    }

    /// Whether the database holds `group`'s tables. A read of a group that is not there finds
    /// nothing.
    pub(crate) fn has(&self, conn: &dyn SqlConn, group: TableGroup) -> Result<bool, HostError> {
        let present = match self.present.get() {
            Some(present) => present,
            None => {
                let stored = self.stored_groups(conn)?;
                self.present.set(Some(stored));
                stored
            }
        };
        Ok(present.has(group))
    }

    /// `sql`'s rows, or none when the database does not hold `group`: a read of a group that is
    /// not there finds nothing.
    pub(crate) fn query_in(
        &self,
        conn: &dyn SqlConn,
        group: TableGroup,
        sql: &str,
        params: &[SqlValue],
    ) -> Result<Vec<Row>, HostError> {
        if !self.has(conn, group)? {
            return Ok(Vec::new());
        }
        Ok(conn.query(sql, params)?)
    }

    /// Run `sql`, an update or a delete of `group`'s rows, unless the database does not hold
    /// `group`: then there is nothing to change.
    pub(crate) fn change_in(
        &self,
        conn: &dyn SqlConn,
        group: TableGroup,
        sql: &str,
        params: &[SqlValue],
    ) -> Result<(), HostError> {
        if self.has(conn, group)? {
            conn.exec(sql, params)?;
        }
        Ok(())
    }

    /// Create the group that holds `table`, as the object's first write to it would: for tests
    /// that seed a table by hand.
    #[doc(hidden)]
    pub fn ensure_table(&self, conn: &dyn SqlConn, table: &str) -> Result<(), HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            let group = TableGroup::of_table(table).ok_or_else(|| {
                HostError::corrupt(format!("{table} is not a table of the schema"))
            })?;
            self.ensure(conn, group)
        })
    }

    /// Whether the database holds `table`, one of the schema's tables.
    pub(crate) fn holds(&self, conn: &dyn SqlConn, table: &str) -> Result<bool, HostError> {
        match TableGroup::of_table(table) {
            Some(group) => self.has(conn, group),
            None => Err(HostError::corrupt(format!("{table} is not a table of the schema"))),
        }
    }

    /// `subquery` (a count or a sum, in parentheses), or `0` when the database does not hold
    /// `group`: for a read that adds up rows across groups.
    pub(crate) fn sum_in(
        &self,
        conn: &dyn SqlConn,
        group: TableGroup,
        subquery: &'static str,
    ) -> Result<&'static str, HostError> {
        Ok(if self.has(conn, group)? { subquery } else { "0" })
    }

    /// How many segments `log` has archived that hold a position after `after`: none before its
    /// first archive.
    pub(crate) fn segments_after(
        &self,
        conn: &dyn SqlConn,
        log: Log,
        after: u64,
    ) -> Result<u64, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Archive,
            "SELECT COUNT(*) FROM gesta_segments WHERE log = ?1 AND last > ?2",
            &[log.as_str().into(), SqlValue::int(after)],
        )?;
        rows.first().map_or(Ok(0), |row| Cols::new(row, "segments").u64(0))
    }

    /// Create `group`'s tables and indexes, unless the database holds them, before a write to
    /// them. A group outside the object's kind is a bug, refused.
    pub(crate) fn ensure(&self, conn: &dyn SqlConn, group: TableGroup) -> Result<(), HostError> {
        if self.has(conn, group)? {
            return Ok(());
        }
        let (eager, lazy) = schema::groups(self.address.kind);
        if !eager.union(lazy).has(group) {
            return Err(HostError::corrupt(format!("{} keeps no {group:?} tables", self.name)));
        }
        for (owner, statement) in STATEMENTS.iter().chain(INDEXES) {
            if *owner == group {
                conn.exec(statement, &[])?;
            }
        }
        let present = self.present.get().unwrap_or(TableGroups::NONE);
        self.present.set(Some(present.with(group)));
        Ok(())
    }

    fn load(&self, conn: &dyn SqlConn) -> Result<Meta, HostError> {
        let rows =
            conn.query("SELECT version, state, state_rev, hlc FROM gesta_meta WHERE id = 1", &[])?;
        let row = rows.first().ok_or_else(|| HostError::corrupt("missing meta row"))?;
        let cols = Cols::new(row, "meta");
        Ok(Meta {
            version: cols.u64(0)?,
            state: cols.json(1)?,
            state_rev: u32::try_from(cols.u64(2)?).unwrap_or(u32::MAX),
            hlc: cols.u64(3)?,
        })
    }

    /// Load state, refolding it from the event log if `STATE_REV` changed since it was written.
    fn load_aggregate(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn AggregateKit,
    ) -> Result<Meta, HostError> {
        let mut meta = self.load(conn)?;
        if meta.state_rev != kit.state_rev() {
            let start = self.fold_start(conn)?;
            self.refold_inline(conn, Log::Events, start, &meta)?;
            let rows = conn.query(
                "SELECT seq, kind, rev, payload, command_id, correlation_id, at, hlc, decision
                 FROM gesta_events WHERE seq > ?1 ORDER BY seq",
                &[SqlValue::int(start)],
            )?;
            let events = rows.iter().map(event_from_row).collect::<Result<Vec<_>, _>>()?;
            meta.state = kit.refold(&events)?;
            meta.state_rev = kit.state_rev();
            conn.exec(
                "UPDATE gesta_meta SET state = ?1, state_rev = ?2 WHERE id = 1",
                &[self.encode("state", &meta.state)?.into(), meta.state_rev.into()],
            )?;
        }
        Ok(meta)
    }

    /// Load state; a view whose `REV` changed refolds from its inbox.
    fn load_consumer(&self, conn: &dyn SqlConn, kit: &dyn ConsumerKit) -> Result<Meta, HostError> {
        let mut meta = self.load(conn)?;
        if self.root_of().is_some() {
            return self.load_root(conn, kit, meta);
        }
        if meta.state_rev == kit.rev() {
            return Ok(meta);
        }
        if kit.kind() == ObjectKind::View {
            self.refold_inline(conn, Log::Inbox, 0, &meta)?;
            let mut state = kit.initial(self.consumer_key())?;
            let rows =
                conn.query("SELECT id, source, seq, event FROM gesta_inbox ORDER BY id", &[])?;
            for row in &rows {
                let entry = inbox_entry(row)?;
                kit.apply(self.consumer_key(), &mut state, &entry.source, &entry.event, &[])?;
            }
            meta.state = state;
        }
        // Policies keep no state to refold, and must never re-react to old events.
        meta.state_rev = kit.rev();
        conn.exec(
            "UPDATE gesta_meta SET version = ?1, state = ?2, state_rev = ?3 WHERE id = 1",
            &[
                SqlValue::int(meta.version),
                self.encode("state", &meta.state)?.into(),
                meta.state_rev.into(),
            ],
        )?;
        Ok(meta)
    }
}

/// [`Receipt::token_overflowed`], read from the encoded token: the same for the receipt a commit
/// returns and for the one a resend rebuilds from storage.
fn overflowed(token: &str) -> bool {
    Token::decode(token).is_ok_and(|token| token.overflowed())
}

/// A view's inbox row (`id, source, seq, event`) as a history entry.
fn inbox_entry(row: &Row) -> Result<HistoryEntry, HostError> {
    let cols = Cols::new(row, "inbox");
    let source = StreamId::parse(cols.str(1)?).ok_or_else(|| HostError::corrupt("inbox source"))?;
    Ok(HistoryEntry { position: cols.u64(0)?, source, event: cols.decode(3)? })
}

fn event_from_row(row: &Row) -> Result<StoredEvent, HostError> {
    let cols = Cols::new(row, "event");
    Ok(StoredEvent {
        seq: cols.u64(0)?,
        kind: cols.str(1)?.to_string(),
        rev: u32::try_from(cols.u64(2)?).unwrap_or(u32::MAX),
        payload: cols.json(3)?,
        meta: EventMeta {
            command_id: cols.str(4)?.to_string(),
            correlation_id: cols.str(5)?.to_string(),
            at: cols.u64(6)?,
            hlc: cols.u64(7)?,
            decision: match row.get(8) {
                None | Some(SqlValue::Null) => None,
                Some(_) => Some(cols.decode(8)?),
            },
        },
    })
}

/// Typed, bounds-checked column access.
pub(crate) struct Cols<'a> {
    row: &'a [SqlValue],
    what: &'static str,
}

impl<'a> Cols<'a> {
    pub(crate) fn new(row: &'a [SqlValue], what: &'static str) -> Self {
        Self { row, what }
    }

    pub(crate) fn get(&self, index: usize) -> Result<&'a SqlValue, HostError> {
        self.row.get(index).ok_or_else(|| {
            HostError::corrupt(format_args!("{}: missing column {index}", self.what))
        })
    }

    pub(crate) fn u64(&self, index: usize) -> Result<u64, HostError> {
        self.get(index)?.as_u64().ok_or_else(|| {
            HostError::corrupt(format_args!(
                "{}: column {index} is not an unsigned integer",
                self.what
            ))
        })
    }

    pub(crate) fn u32(&self, index: usize) -> Result<u32, HostError> {
        u32::try_from(self.u64(index)?).map_err(HostError::corrupt)
    }

    pub(crate) fn i64(&self, index: usize) -> Result<i64, HostError> {
        self.get(index)?.as_i64().ok_or_else(|| {
            HostError::corrupt(format_args!("{}: column {index} is not an integer", self.what))
        })
    }

    pub(crate) fn str(&self, index: usize) -> Result<&'a str, HostError> {
        self.get(index)?.as_str().ok_or_else(|| {
            HostError::corrupt(format_args!("{}: column {index} is not text", self.what))
        })
    }

    fn json(&self, index: usize) -> Result<Json, HostError> {
        self.decode(index)
    }

    pub(crate) fn decode<T: serde::de::DeserializeOwned>(
        &self,
        index: usize,
    ) -> Result<T, HostError> {
        serde_json::from_str(self.str(index)?)
            .map_err(|e| HostError::corrupt(format_args!("{}: column {index}: {e}", self.what)))
    }
}

/// A caller's value on its way in, with what sealing it needs.
#[derive(Clone, Copy)]
struct Ingressing<'a> {
    payload: &'a Json,
    plan: &'a SealPlan,
    keys: &'a SealKeys,
}

impl<'a> Ingressing<'a> {
    /// A command from inside the model (a policy's, a saga's, a timer's): it carries boxes only,
    /// and the backstop refuses its commit if it does not.
    fn internal(payload: &'a Json) -> Self {
        Self { payload, plan: &ingress::NO_PLAN, keys: &ingress::NO_KEYS }
    }
}

/// Sealing within one transaction: the keys in hand, and an own key made for this commit.
struct Sealing<'a> {
    plan: &'a SealPlan,
    keys: SealKeys,
    vault: Option<Rc<Unlocked>>,
    /// The aggregate's own key, made in this transaction: written only if the commit is.
    made: Option<(String, Wrapped)>,
}

impl Sealing<'_> {
    /// What a fingerprint covers: each plain value as a HMAC under its subject's key.
    fn view<'v>(&self, value: &'v Json) -> Result<Cow<'v, Json>, HostError> {
        if !self.plan.seals() {
            return Ok(Cow::Borrowed(value));
        }
        ingress::fingerprint_view(value, &self.keys).map(Cow::Owned)
    }

    fn seal<'v>(
        &self,
        object: &Object,
        value: &'v Json,
        command_id: &str,
    ) -> Result<Cow<'v, Json>, HostError> {
        let Some(vault) = &self.vault else { return Ok(Cow::Borrowed(value)) };
        let site = Site { model: object.model.name(), object: &object.name, command_id };
        let mut sealed = value.clone();
        ingress::seal(&mut sealed, &site, &self.keys, vault.entropy())?;
        Ok(Cow::Owned(sealed))
    }

    /// Write the own key this commit made.
    fn store(&self, object: &Object, conn: &dyn SqlConn) -> Result<(), HostError> {
        match &self.made {
            Some((subject, wrapped)) => object.insert_key(conn, subject, wrapped),
            None => Ok(()),
        }
    }
}

/// Whether `message` carries an aggregate's history: one of its events, what a projection made
/// of one, or backfill's feed of one. While the aggregate rewrites its history, the drain holds
/// these back, so the copies step can rewrite them before they are sent.
/// Event `seq` of an instance whose history a delete removed: dropped, its meta gone with it.
fn deleted_event(seq: u64) -> StoredEvent {
    StoredEvent {
        seq,
        kind: gesta_core::DROPPED_KIND.to_string(),
        rev: 0,
        payload: Json::Null,
        meta: EventMeta {
            command_id: String::new(),
            correlation_id: String::new(),
            at: 0,
            hlc: 0,
            decision: None,
        },
    }
}

/// The entry of a handler's lane that `message` is: what a stop of the lane is reported with.
fn entry_seq(message: &Message) -> u64 {
    match message {
        Message::Sink { event, .. } => event.seq,
        Message::RewriteSink { seq, .. } => *seq,
        Message::Recall { through, .. } => *through,
        _ => 0,
    }
}

fn carries_history(message: &Message) -> bool {
    matches!(
        message,
        Message::Event { .. }
            | Message::Project { .. }
            | Message::Sink { .. }
            | Message::Control { control: Control::Feed { .. } }
    )
}

#[cfg(test)]
mod tests {
    use gesta_core::{Message, StreamId};

    use super::is_skipped;

    #[test]
    fn a_skipped_body_is_told_apart_by_its_leading_tag() {
        let skipped = Message::Skipped {
            source: StreamId::new("Tally", "a"),
            seq: 1,
            error: "refused".into(),
            projection: Some("Ledger".into()),
        };
        assert!(is_skipped(&serde_json::to_string(&skipped).unwrap()));
        let other = Message::Decided { tx: "t".into(), committed: true };
        assert!(!is_skipped(&serde_json::to_string(&other).unwrap()));
    }
}
