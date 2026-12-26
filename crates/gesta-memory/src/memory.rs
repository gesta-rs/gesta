use std::{
    borrow::Cow,
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, btree_map},
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
    sync::Arc,
};

use gesta_core::{
    Address, BindingKind, Control, Dialect, Joiner, Json, Message, Millis, Model, ObjectKind,
    Queued, SendMeta, SqlArg, Statement, StoredEvent, StreamId, Target,
};
use gesta_host::{
    Applied, Archive, ArchiveError, CaughtUp, CommandRequest, CommandResponse, CompactStep,
    Compacted, CompactionStatus, Cursor, DeadLetter, DiscoverStep, HistoryEntry, HistoryPage,
    HostError, ItemOutcome, KeyAnswer, Lane, LaneReport, Limits, LocalStep, MergeStep, Note,
    Object, ProjectionRead, ProjectionStatus, PullAnswer, PullRequest, PullStep, ReadAfter,
    Receipt, RefoldStep, RemovedPage, Resume, RevealError, RewriteRequest, RewriteResponse,
    RewriteStep, RunStatus, SealKeys, SegmentPlan, SegmentRef, Snapshot, SqlConn, SqlValue, Token,
    TokenKeys, Work,
    compaction::{self, KeepError},
    handlers::{self, Handlers},
    ingress, panic_message, projections,
    projections::Schema,
    reveal::Answer,
    vault::{Entropy, KEY_CACHE_CAPACITY, KeyCache, RootKey, Roots, Unlocked},
};
use gesta_sqlite_migrations::Migration;
use sha2::{Digest, Sha256};

mod decide;
mod follow;
mod rotation;
mod watch;

use follow::FOLLOW;
pub use watch::{WatchId, Watcher};

use crate::{
    EPOCH, SqliteConn,
    archive::{ArchiveFaults, MemoryArchive},
    d1::FakeD1,
    explore::{Fault, Step},
    oracle::{Causes, Oracle, Traced},
};

/// An object as Memory hosts it: with Memory's limits and the model's vault.
fn host(
    model: Arc<Model>,
    name: &str,
    limits: Limits,
    vault: &Option<Rc<Unlocked>>,
) -> Result<Object, HostError> {
    let object = Object::from_name(model, name)?.with_limits(limits);
    Ok(match vault {
        Some(vault) => object.with_vault(vault.clone()),
        None => object,
    })
}

/// The model's vault in memory. Each root is derived from its binding's name, so every Memory
/// (and every build of one model) holds the same roots; randomness is [`LabelledEntropy`].
fn memory_vault(model: &Model) -> Option<Rc<Unlocked>> {
    let vault = model.vault()?;
    let root = |binding: &str| {
        let digest = Sha256::new()
            .chain_update(b"gesta-memory-root\0")
            .chain_update(binding.as_bytes())
            .finalize();
        RootKey::from_bytes(digest.into())
    };
    let older = vault.older_bindings().iter().map(|binding| root(binding)).collect();
    let roots = Roots::new(root(vault.root_binding()), older);
    Some(Rc::new(Unlocked::new(roots, Box::new(LabelledEntropy))))
}

/// Memory's randomness: bytes derived from the label alone (SHA-256 in counter mode), so a value
/// sealed at the same place in the same command gets the same nonce in every schedule, and the
/// explorer can compare schedules byte for byte. Never outside tests: see [`Entropy::fill`].
struct LabelledEntropy;

impl Entropy for LabelledEntropy {
    fn fill(&self, label: &str, out: &mut [u8]) -> Result<(), String> {
        for (block, chunk) in out.chunks_mut(32).enumerate() {
            let digest = Sha256::new()
                .chain_update(b"gesta-memory-entropy\0")
                .chain_update(label.as_bytes())
                .chain_update((block as u64).to_be_bytes())
                .finalize();
            for (byte, d) in chunk.iter_mut().zip(digest.iter()) {
                *byte = *d;
            }
        }
        Ok(())
    }
}

/// Upper bound on alarms per `settle`, to turn a policy loop into an error instead of a hang.
const MAX_ALARMS: usize = 100_000;

/// A Postgres binding's database: its connection, then (dropped after it) the database.
#[cfg(feature = "postgres")]
struct PgStore {
    db: crate::postgres::PgDatabase,
    _database: crate::postgres::TestDatabase,
}

/// How long [`Memory::projected`] waits, in virtual time: the platforms' default read wait
/// (`GESTA_READ_WAIT_MS`).
pub const READ_WAIT: Millis = 5_000;

/// Seeded fault injection for deliveries.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Faults {
    /// Probability that a delivery fails before the receiver sees it.
    pub fail_delivery: f64,
    /// Probability that the receiver commits but the sender never hears back (so it redelivers).
    pub lose_ack: f64,
    /// Probability that a delivery to an object is refused because the object is overloaded: no
    /// attempt is counted.
    pub overloaded: f64,
    pub seed: u64,
}

/// One entry memory keeps for a handler projection given no handler ([`Memory::sink`]).
#[derive(Debug, Clone, PartialEq)]
pub struct SinkEntry {
    /// `{projection}/{stream}/{seq}`, as a handler hears it.
    pub key: String,
    pub stream: StreamId,
    pub seq: u64,
    pub kind: String,
    /// The event, upcast to its current revision.
    pub event: Json,
}

/// Where an injected crash strikes a background step ([`Memory::crash_at`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Crash {
    /// The step never happens.
    Before,
    /// The step takes effect, and the isolate dies before anything learns of it (a lost answer).
    After,
}

/// Who caused a journal entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Origin {
    /// A command sent through the front door (`Memory::send`).
    Client,
    /// History appended with `Memory::record`.
    Seed,
    /// A delivery from another object's outbox (a policy's command).
    Delivery { from: String },
    /// A timer the aggregate scheduled for itself (`Cx::schedule_self`).
    Timer,
    /// A part of decision `tx`: recorded at its primary's commit point, or at a participant
    /// once the outcome reached it.
    Decision { tx: String },
}

/// Something observable that happened, in order.
#[derive(Debug, Clone, PartialEq)]
pub enum JournalEntry {
    Committed {
        stream: StreamId,
        events: Vec<StoredEvent>,
        origin: Origin,
    },
    Rejected {
        target: Address,
        command: String,
        rejection: Json,
        origin: Origin,
    },
    DeadLettered {
        from: String,
        dead: DeadLetter,
    },
    /// View key or saga `object` refused an event for a `reason` that can quote another instance's
    /// events: `{source}:{seq}: {error}`. The event's dead letter says only that: its source's, if
    /// it was being delivered ([`gesta_host::Object::refusal`]), or the view key's own, if the key
    /// held it ([`gesta_host::Object::take_refused`]).
    Refused {
        object: String,
        reason: String,
    },
    /// A policy's message reached its queue (again, if an acknowledgement was lost).
    Enqueued {
        queue: String,
        message: Queued,
        from: String,
    },
    /// A commit or saga step at `object` dropped `count` marks to keep a message under
    /// [`gesta_core::MAX_MARKS`].
    MarksDropped {
        object: String,
        count: usize,
    },
    /// View key `object` applied `count` parked events out of order: their causes never came
    /// within [`Limits::park_timeout`].
    ParkedTooLong {
        object: String,
        count: usize,
    },
    /// Participant `object` recorded `count` decided parts past [`Limits::max_commit_bytes`]: a
    /// participant does not refuse what was decided.
    OversizedParts {
        object: String,
        count: usize,
    },
    /// `object` dropped `count` copies of events their instance has removed: a rewrite reached
    /// them, and its handler could not decide them.
    RecallDropped {
        object: String,
        count: usize,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum MemoryError {
    #[error(transparent)]
    Host(#[from] HostError),
    #[error("the domain did not settle after {0} alarms (a policy loop?)")]
    NotSettling(usize),
    #[error("database {database}: {error}")]
    Database { database: String, error: String },
}

impl From<gesta_host::CodecError> for MemoryError {
    fn from(error: gesta_host::CodecError) -> Self {
        MemoryError::Host(error.into())
    }
}

impl gesta_host::DomainError for MemoryError {
    /// An object's error maps as on every platform; a domain that does not settle (a policy
    /// loop) and a database error are 500s.
    fn status(&self) -> u16 {
        match self {
            MemoryError::Host(error) => error.status(),
            MemoryError::NotSettling(_) | MemoryError::Database { .. } => 500,
        }
    }

    fn retryable(&self) -> bool {
        matches!(self, MemoryError::Host(error) if error.retryable())
    }

    fn defer(&self) -> Option<Millis> {
        match self {
            MemoryError::Host(error) => error.defer(),
            _ => None,
        }
    }
}

/// The in-process client: a command is handled at once ([`Memory::send`]), a read after a token
/// runs deliveries until the key catches up ([`Memory::read_after`]), and a rewrite runs alarms
/// until it ends ([`Memory::rewrite_waiting`]).
impl gesta_host::Domain for Memory {
    type Error = MemoryError;

    async fn compact_history(&self, target: &Address) -> Result<Compacted, MemoryError> {
        // As the Worker's front does: a compaction the model lacks is not found.
        if !self.inner.borrow().model.can_compact(&target.name) {
            return Err(HostError::UnknownObject(format!("compaction of {}", target.name)).into());
        }
        Ok(Memory::compact(self, target)?)
    }

    async fn command(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, MemoryError> {
        Ok(self.send(target, request)?)
    }

    async fn decision(
        &self,
        request: &gesta_host::DecideRequest,
    ) -> Result<CommandResponse, MemoryError> {
        Ok(self.decide(request)?)
    }

    async fn merge_tokens(&self, left: &Token, right: &Token) -> Result<Token, MemoryError> {
        let inner = self.inner.borrow();
        Ok(inner.token_keys.merge(inner.model.name(), left, right)?)
    }

    async fn read(&self, target: &Address) -> Result<Snapshot, MemoryError> {
        Ok(Memory::read(self, target)?)
    }

    async fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, MemoryError> {
        Memory::read_after(self, target, token)
    }

    async fn projected(&self, projection: &str, token: &Token) -> Result<CaughtUp, MemoryError> {
        Memory::projected(self, projection, token)
    }

    async fn reveal(&self, sealed: &[Json]) -> Result<Vec<Answer>, MemoryError> {
        Ok(Memory::reveal(self, sealed)?)
    }

    async fn forget(&self, subject: &str) -> Result<(), MemoryError> {
        Ok(Memory::forget(self, subject)?)
    }

    async fn rewrite_history(
        &self,
        target: &Address,
        request: &RewriteRequest,
    ) -> Result<RewriteResponse, MemoryError> {
        // As the Worker's front does: a rewrite the aggregate lacks is not found.
        if !self.inner.borrow().model.can_rewrite(&target.name, &request.rewrite) {
            let what = format!("rewrite {} of {}", request.rewrite, target.name);
            return Err(HostError::UnknownObject(what).into());
        }
        self.rewrite_waiting(target, request)
    }
}

/// What a `settle` did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Settled {
    pub alarms: usize,
    pub delivered: usize,
}

fn is_lane_or_close_report(message: &Message) -> bool {
    matches!(
        message,
        Message::Lane { .. }
            | Message::Control { control: Control::Close { .. } | Control::Closed { .. } }
    )
}

struct Slot {
    db: SqliteConn,
    object: Object,
    alarm: Option<Millis>,
    /// The object's clock when this slot was last handed out ([`Inner::slot`]).
    now: Millis,
    /// The build this object runs: the model's latest, unless a rollout has not reached it yet
    /// ([`Memory::begin_rollout`]).
    model: Arc<Model>,
    /// What its background work does next, held in memory between steps as an isolate holds it
    /// across awaits (the explorer's steps only; a crash or an upgrade loses it).
    next: Option<Continuation>,
    /// Its outbox heads and jobs, whenever due, as of a count of writes
    /// ([`SqliteConn::total_changes`]): the explorer asks at every step.
    work: Option<(u64, Work)>,
    /// The most events a view key's merge buffer held after a commit ([`Memory::merge_peak`]).
    merge_peak: u64,
    /// The sockets watching it ([`Memory::watch`]), kept across restarts as the platform
    /// keeps hibernatable sockets.
    sockets: Vec<watch::Sock>,
    /// The scheduling clock (`Inner::now`, unskewed) when this slot was last handed out:
    /// watch deadlines and alarms use it.
    wall: Millis,
    /// Its state at each point it reached while watched, read after each transaction: the
    /// oracle state frames are checked against ([`Memory::state_at`]).
    points: BTreeMap<(u32, u64), Json>,
    /// When its alarm's watch step is next due: now while a socket is behind, else the earliest
    /// deadline, as its last pass found.
    watch_at: Option<Millis>,
    /// Its followers and what they were told, or a relay's standing ([`gesta_host::follow`]): the
    /// instance's memory.
    following: follow::Following,
}

/// The rest of a background job that spans steps: a fetch the refold asked for, a segment
/// planned or written and not yet sealed.
enum Continuation {
    /// Read the segment the refold asked for.
    RefoldFetch(SegmentRef),
    /// Fold the segment read (`None`: not in the archive), or back off if the read failed.
    RefoldFold(SegmentRef, Result<Option<Vec<u8>>, String>),
    /// Read the segment discovery asked for.
    DiscoverFetch(SegmentRef),
    /// Route pages of the segment read (`None`: missing or unreadable, which discovery waits
    /// out), kept while discovery has more to read.
    DiscoverRoute(SegmentRef, Option<Vec<u8>>),
    /// Write the planned segment.
    ArchivePut(SegmentPlan),
    /// Seal the segment if it was written, else back off.
    ArchiveSeal(SegmentPlan, bool),
    /// Fetch the keys a rewrite's next page seals under (the segment it read, if any, kept).
    RewriteKeys(Vec<String>, Option<Fetched>),
    /// Read the segment a rewrite asked for.
    RewriteFetch(SegmentRef),
    /// Take the rewrite's next step with the keys and the segment fetched.
    RewriteWith(SealKeys, Option<Fetched>),
    /// Write a segment's next generation.
    RewritePut(gesta_host::SegmentPut),
    /// Swap the new generation in if it was written, else back off.
    RewriteSwap(gesta_host::SegmentPut, bool),
    /// Read the segment a compaction is about to remove.
    CompactFetch(SegmentRef),
    /// Take the compaction's next step with the segment read, or back off if the read failed.
    CompactWith(SegmentRef, Result<Option<Vec<u8>>, String>),
    /// Hand a page to the keeper.
    CompactKeep(RemovedPage),
    /// Remove the page if the keeper took it, else back off.
    CompactRemove(RemovedPage, Result<(), KeepError>),
    /// Delete a key queued as garbage from the archive.
    GarbageDelete(String),
    /// Remove the key's row if the delete succeeded, else back off.
    GarbageCollect(String, bool),
    /// Ask the source for the history the merge asked for.
    MergePull(PullRequest),
    /// Merge on, with the source's answer.
    MergeApply(PullAnswer),
    /// Prepare the attempt's participant at this index (a call from the primary).
    DecidePrepare(gesta_host::DecisionPlan, usize),
    /// Commit the attempt if every participant prepared, else abort it.
    DecideFinish(gesta_host::DecisionPlan, bool),
    /// Ask the primary for the outcome of the attempt this participant holds an intent for.
    AskPrimary { primary: String, tx: String },
    /// Apply what the primary answered.
    AskAnswer { tx: String, verdict: gesta_host::Verdict },
}

/// A segment read from the archive for a step: `None` if the archive has nothing at its key.
type Fetched = (SegmentRef, Option<Vec<u8>>);

/// The background jobs' names, as the host stores them.
const REFOLD: &str = "refold";
const DISCOVER: &str = "discover";
const MERGE: &str = "merge";
const RELEASE: &str = "release";
const GARBAGE: &str = "garbage";
const REWRITE: &str = "rewrite";
const COMPACT: &str = "compact";
/// The alarm's watch step ([`Inner::run_watch`]), as the explorer names it.
const WATCH: &str = "watch";

/// The order an alarm runs background jobs in: decisions, refold, discover, merge, archive, then
/// a rewrite (which waits for a pending segment to seal), then a compaction (which waits for the
/// rewrite).
fn job_rank(job: &str) -> u8 {
    match job {
        decide::DECIDE => 0,
        decide::ASK => 1,
        REFOLD => 2,
        DISCOVER => 3,
        MERGE => 4,
        REWRITE => 6,
        COMPACT => 7,
        _ => 5,
    }
}

impl Continuation {
    fn job(&self) -> &'static str {
        match self {
            Self::RefoldFetch(_) | Self::RefoldFold(..) => REFOLD,
            Self::DiscoverFetch(_) | Self::DiscoverRoute(..) => DISCOVER,
            Self::ArchivePut(_) | Self::ArchiveSeal(..) => "archive",
            Self::GarbageDelete(_) | Self::GarbageCollect(..) => GARBAGE,
            Self::RewriteKeys(..)
            | Self::RewriteFetch(_)
            | Self::RewriteWith(..)
            | Self::RewritePut(_)
            | Self::RewriteSwap(..) => REWRITE,
            Self::CompactFetch(_)
            | Self::CompactWith(..)
            | Self::CompactKeep(_)
            | Self::CompactRemove(..) => COMPACT,
            Self::DecidePrepare(..) | Self::DecideFinish(..) => decide::DECIDE,
            Self::AskPrimary { .. } | Self::AskAnswer { .. } => decide::ASK,
            Self::MergePull(_) | Self::MergeApply(_) => MERGE,
        }
    }
}

/// The same SQLite transaction for a domain object and for vault maintenance by opaque id.
fn transaction<T>(
    db: &SqliteConn,
    f: impl FnOnce(&SqliteConn) -> Result<T, HostError>,
) -> Result<T, HostError> {
    db.begin()?;
    let result = catch_unwind(AssertUnwindSafe(|| f(db)))
        .unwrap_or_else(|panic| Err(HostError::Panicked(panic_message(panic.as_ref()))))
        .and_then(|value| {
            db.commit()?;
            Ok(value)
        });
    if result.is_err() {
        let _ = db.rollback();
    }
    result
}

impl Slot {
    /// One transaction: commit on `Ok`, roll back on `Err` or panic (as Durable Objects do).
    /// An operation refused because a refold must run in the background schedules it, in a
    /// transaction of its own (as the Cloudflare host does), so the job outlives the rollback.
    fn tx<T>(
        &mut self,
        f: impl FnOnce(&SqliteConn, &Object) -> Result<Applied<T>, HostError>,
    ) -> Result<T, HostError> {
        let result = self.run(f);
        if let Err(HostError::Refolding { .. }) = &result {
            let now = self.now;
            let _ = self.run(|db, object| object.schedule_refold(db, now));
        }
        result
    }

    fn run<T>(
        &mut self,
        f: impl FnOnce(&SqliteConn, &Object) -> Result<Applied<T>, HostError>,
    ) -> Result<T, HostError> {
        let writes = self.db.total_changes();
        match transaction(&self.db, |db| f(db, &self.object)) {
            Ok(applied) => {
                if self.object.address().kind.folds_view() {
                    let held = self.object.merge_buffer(&self.db).unwrap_or(0);
                    self.merge_peak = self.merge_peak.max(held);
                }
                if let Some(at) = applied.alarm {
                    self.alarm = Some(at);
                }
                self.record_point();
                self.push_watches();
                self.moved(self.db.total_changes() != writes);
                // Memory is for tests: a group created too late fails the call that healed it,
                // where a retried delivery would hide it.
                match self.object.take_healed() {
                    Some(table) => Err(HostError::Healed {
                        object: self.object.name().to_string(),
                        table: table.to_string(),
                    }),
                    None => Ok(applied.value),
                }
            }
            Err(error) => {
                self.object.rolled_back(&error);
                Err(error)
            }
        }
    }

    /// One refold step, folding `fetched` if the last step asked for it.
    fn run_refold_step(
        &mut self,
        fetched: Option<&(SegmentRef, Option<Vec<u8>>)>,
        now: Millis,
    ) -> Result<RefoldStep, HostError> {
        self.tx(|db, object| {
            let page = fetched.map(|(segment, bytes)| (segment, bytes.as_deref()));
            object.refold(db, page, now)
        })
    }

    /// Its outbox heads and jobs, whenever due ([`Object::work`] at the end of time), read
    /// again only after something was written.
    fn work(&mut self) -> Result<Work, HostError> {
        let changes = self.db.total_changes();
        if let Some((at, work)) = &self.work
            && *at == changes
        {
            return Ok(work.clone());
        }
        let work = self.object.work(&self.db, Millis::MAX)?;
        self.work = Some((changes, work.clone()));
        Ok(work)
    }

    fn committed_events(&mut self, receipt: &Receipt) -> Result<Vec<StoredEvent>, HostError> {
        if receipt.duplicate || receipt.events == 0 {
            return Ok(Vec::new());
        }
        let after = receipt.version - receipt.events;
        let limit = usize::try_from(receipt.events).unwrap_or(usize::MAX);
        self.tx(|db, object| object.events(db, after, limit).map(Applied::new))
    }
}

/// Where a transaction the oracle traces started: the outbox's last row, the stream's last
/// seq, a saga's record.
struct TraceStart {
    row: i64,
    seq: i64,
    state: Option<String>,
}

/// The integers in the first column of `sql`'s rows; none if it fails (a table not created yet,
/// or dropped).
fn ints(db: &SqliteConn, sql: &str, params: &[SqlValue]) -> Vec<i64> {
    db.query(sql, params)
        .map(|rows| {
            rows.iter()
                .filter_map(|row| match row.first() {
                    Some(SqlValue::Integer(value)) => Some(*value),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default()
}

impl Slot {
    fn trace_start(&self) -> TraceStart {
        let kind = self.object.address().kind;
        let last = |sql: &str| ints(&self.db, sql, &[]).first().copied().unwrap_or(0);
        TraceStart {
            row: last("SELECT MAX(id) FROM gesta_outbox"),
            seq: if kind == ObjectKind::Aggregate {
                last("SELECT MAX(seq) FROM gesta_events")
            } else {
                0
            },
            state: (kind == ObjectKind::Saga).then(|| self.saga_record()).flatten(),
        }
    }

    fn saga_record(&self) -> Option<String> {
        let rows = self.db.query("SELECT state FROM gesta_meta WHERE id = 1", &[]).ok()?;
        match rows.first()?.first()? {
            SqlValue::Text(text) => Some(text.clone()),
            _ => None,
        }
    }

    /// What the transactions since `start` committed and staged.
    fn trace_end(&self, start: &TraceStart) -> Traced {
        let address = self.object.address();
        let committed = (address.kind == ObjectKind::Aggregate).then(|| {
            let seqs = ints(
                &self.db,
                "SELECT seq FROM gesta_events WHERE seq > ?1 ORDER BY seq",
                &[start.seq.into()],
            );
            let stream = StreamId::new(&address.name, &address.key).to_string();
            (stream, seqs.into_iter().filter_map(|seq| u64::try_from(seq).ok()).collect())
        });
        let staged = ints(
            &self.db,
            "SELECT id FROM gesta_outbox WHERE id > ?1 ORDER BY id",
            &[start.row.into()],
        );
        let stepped = address.kind == ObjectKind::Saga && self.saga_record() != start.state;
        Traced { committed, staged, stepped }
    }
}

/// An entry of memory's own record of a handler projection: when it first arrived, and the event
/// it holds.
struct Sunk {
    order: u64,
    entry: SinkEntry,
    event: StoredEvent,
}

/// Apply rewrite `name` (or a delete) to `event`, a copy a store of memory's own holds. Whether
/// the store keeps it: not one dropped, that the handler cannot decide, or whose replacement
/// would have to be sealed, which a store's own handler would do.
fn recall_kept(model: &Model, name: &str, input: &Json, event: &mut StoredEvent) -> bool {
    let new =
        catch_unwind(AssertUnwindSafe(|| model.rewrite(name).map(|kit| kit.rewrite(input, event))));
    match new {
        Ok(Some(Ok(None))) => true,
        Ok(Some(Ok(Some(new)))) if !new.is_dropped() => {
            let sealed = ingress::plan_stored(&new.payload, usize::MAX);
            *event = new;
            sealed.is_ok_and(|plan| !plan.seals())
        }
        _ => false,
    }
}

struct Inner {
    model: Arc<Model>,
    token_keys: TokenKeys,
    /// The handler projections' implementations ([`Memory::with_handlers`]); without them,
    /// memory keeps what each is sent ([`Memory::sink`]).
    handlers: Option<Rc<Handlers>>,
    /// What each handler projection was sent, when no handlers were given: its entries by key,
    /// with the order each first arrived in.
    sinks: BTreeMap<String, BTreeMap<String, Sunk>>,
    /// The order of the next entry to arrive in `sinks`.
    next_sink: u64,
    /// What each instance's compactions removed, by stream and position, when no handlers were
    /// given ([`Memory::kept`]).
    kept: BTreeMap<String, BTreeMap<u64, StoredEvent>>,
    /// The recalls memory's own records applied: `(lane, stream, rewrite)`. A store applies each
    /// once.
    recalled: BTreeSet<(String, String, String)>,
    objects: BTreeMap<String, Slot>,
    /// Objects the running build no longer hosts, storage and all, as Cloudflare keeps an
    /// orphaned Durable Object's: a later build that hosts them again finds them as they were.
    orphans: BTreeMap<String, Slot>,
    now: Millis,
    limits: Limits,
    faults: Faults,
    /// Prefixes of the targets faults reach; every target when empty.
    fault_targets: Vec<String>,
    rng: u64,
    journal: Vec<JournalEntry>,
    /// Every message each queue received, duplicates included.
    queues: BTreeMap<String, Vec<Queued>>,
    /// Stand-ins for D1 databases, by binding name, created on first use.
    databases: BTreeMap<String, FakeD1>,
    /// A database of the test Postgres server for each Postgres binding, made on first use.
    #[cfg(feature = "postgres")]
    postgres: BTreeMap<String, PgStore>,
    /// How far each object's clock is from `now` (ms; negative is behind), by object name.
    skew: BTreeMap<String, i64>,
    /// The stand-in for the model's archive bucket (one per model, as on Cloudflare).
    archive: MemoryArchive,
    /// Background steps run so far ([`Inner::step`]).
    steps: usize,
    /// The step an injected crash strikes, and where.
    crash: Option<(usize, Crash)>,
    /// A delivery fault the explorer forces on the next delivery ([`Fault::Fail`],
    /// [`Fault::LostAck`]), consumed by it.
    forced: Option<Fault>,
    /// Causality as the transactions ran ([`Memory::causes`]).
    oracle: Oracle,
    /// The model's vault, its roots derived from their binding names ([`memory_vault`]).
    vault: Option<Rc<Unlocked>>,
    /// The vault's coordinator and holder shards outlive isolate and model upgrades.
    rotation: rotation::Index,
    /// Named subjects' keys, kept for sealing as a Worker isolate keeps them.
    key_cache: KeyCache,
    /// Run for the explorer: a delivered decision holds, and its primary's `decide` job
    /// finishes it in steps of their own ([`Inner::deliver_decide`]).
    stepwise: bool,
    /// What each decision attempt's request followed, by attempt: its events' causes, for the
    /// oracle.
    decision_causes: BTreeMap<String, Causes>,
    /// The next socket's id ([`Memory::watch`]).
    next_socket: u64,
    /// Watchers memory holds for the explorer and stories ([`crate::World::watch`]).
    held: Vec<watch::Held>,
}

impl Inner {
    /// The wall clock of object `name`: `now`, skewed as [`Memory::set_skew`] says. Objects
    /// commit and apply by their own clock; scheduling (backoff, alarms) uses `now`.
    fn clock(&self, name: &str) -> Millis {
        let skew = self.skew.get(name).copied().unwrap_or(0);
        self.now.saturating_add_signed(skew)
    }

    fn slot(&mut self, name: &str) -> Result<&mut Slot, HostError> {
        let now = self.clock(name);
        let wall = self.now;
        let slot = match self.objects.entry(name.to_string()) {
            btree_map::Entry::Occupied(entry) => entry.into_mut(),
            btree_map::Entry::Vacant(entry) => {
                let model = self.model.clone();
                let object = host(model.clone(), name, self.limits, &self.vault)?;
                let slot = match self.orphans.remove(name) {
                    Some(orphan) => Slot { object, model, next: None, ..orphan },
                    None => {
                        let db = SqliteConn::open_in_memory()?;
                        let merge_peak = 0;
                        Slot {
                            db,
                            object,
                            alarm: None,
                            now,
                            model,
                            next: None,
                            work: None,
                            merge_peak,
                            sockets: Vec::new(),
                            wall,
                            points: BTreeMap::new(),
                            watch_at: None,
                            following: follow::Following::default(),
                        }
                    }
                };
                entry.insert(slot)
            }
        };
        slot.now = now;
        slot.wall = wall;
        Ok(slot)
    }

    /// The keys of the named subjects `value` seals under ([`Memory::fetch_keys`]).
    fn fetch_keys(&mut self, target: &Address, value: &Json) -> Result<SealKeys, HostError> {
        let name = self.model.object_name(target);
        let plan = host(self.model.clone(), &name, self.limits, &self.vault)?.plan(value)?;
        let named: Vec<String> = plan.named().map(str::to_string).collect();
        self.fetch_named(&named, false)
    }

    /// The keys of subjects `named`, from the cache or their holders: each `s:{subject}` from its
    /// key object, and each `o:{instance}` from the instance, for a recall's replacements at a
    /// view key. A forgotten subject refuses a command with 410; for a rewrite
    /// (`forgotten_ok`), it is recorded in the keys instead ([`SealKeys::forgotten`]).
    fn fetch_named(&mut self, named: &[String], forgotten_ok: bool) -> Result<SealKeys, HostError> {
        let mut keys = SealKeys::default();
        for to in named {
            let to = to.as_str();
            let now = self.now;
            if let Some(key) = self.key_cache.get(to, now) {
                keys.insert(to, key);
                continue;
            }
            let holder = match to.strip_prefix("o:") {
                Some(instance) => instance.to_string(),
                None => {
                    let subject = to.strip_prefix("s:").unwrap_or(to);
                    self.model.object_name(&Address::key(subject))
                }
            };
            let clock = self.clock(&holder);
            let wrapped = match self.key_call(&holder, |db, object| object.key_get(db, clock))? {
                KeyAnswer::Key(wrapped) => wrapped,
                KeyAnswer::Forgotten if forgotten_ok => {
                    keys.forgotten(to);
                    continue;
                }
                KeyAnswer::Forgotten => {
                    return Err(HostError::Forgotten { subject: to.to_owned() });
                }
                KeyAnswer::Absent => {
                    return Err(HostError::Corrupt(format!("{holder} made no key")));
                }
            };
            let vault = self.vault.clone().ok_or_else(|| {
                HostError::VaultUnavailable("the vault's root keys are not loaded".into())
            })?;
            let key = vault.roots().unwrap(&wrapped, self.model.name(), to)?;
            self.key_cache.put(to, key.clone(), now);
            keys.insert(to, key);
        }
        Ok(keys)
    }

    /// SplitMix64: deterministic, seedable, no dependencies.
    fn roll(&mut self, probability: f64) -> bool {
        if probability <= 0.0 {
            return false;
        }
        self.rng = self.rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        ((z >> 11) as f64 / (1u64 << 53) as f64) < probability
    }

    /// Whether injected faults reach the lane to `target` ([`Memory::set_fault_targets`]).
    fn aimed(&self, target: &str) -> bool {
        self.fault_targets.is_empty()
            || self.fault_targets.iter().any(|prefix| target.starts_with(prefix.as_str()))
    }

    /// Whether this delivery to `target` fails before the receiver sees it: forced by the
    /// explorer, or rolled against [`Faults::fail_delivery`].
    fn fails(&mut self, target: &str) -> bool {
        if self.forced == Some(Fault::Fail) {
            self.forced = None;
            return true;
        }
        let probability = self.faults.fail_delivery;
        self.aimed(target) && self.roll(probability)
    }

    /// Whether this delivery's acknowledgement is lost: forced, or rolled against
    /// [`Faults::lose_ack`].
    fn loses_ack(&mut self, target: &str) -> bool {
        if self.forced == Some(Fault::LostAck) {
            self.forced = None;
            return true;
        }
        let probability = self.faults.lose_ack;
        self.aimed(target) && self.roll(probability)
    }

    fn journal_response(
        &mut self,
        name: &str,
        target: &Address,
        command: &str,
        response: &CommandResponse,
        origin: Origin,
    ) -> Result<(), HostError> {
        match response {
            CommandResponse::Accepted { receipt } => {
                let events = self.slot(name)?.committed_events(receipt)?;
                if !events.is_empty() {
                    self.journal.push(JournalEntry::Committed {
                        stream: receipt.stream.clone(),
                        events,
                        origin,
                    });
                }
            }
            CommandResponse::Rejected { rejection } => self.journal.push(JournalEntry::Rejected {
                target: target.clone(),
                command: command.to_string(),
                rejection: rejection.clone(),
                origin,
            }),
            CommandResponse::CommandIdReused { .. } => {}
        }
        Ok(())
    }

    /// Whether object `name` caught up with `token`, running due alarms until it has or
    /// nothing is due ([`Memory::read_after`]).
    fn wait_for(&mut self, name: &str, token: &Token) -> Result<bool, MemoryError> {
        let mut alarms = 0;
        loop {
            if self.slot(name)?.tx(|db, object| object.caught_up(db, token).map(Applied::new))? {
                return Ok(true);
            }
            if token.overflowed() {
                return Ok(false);
            }
            let Some(next) = self.next_due(None) else { return Ok(false) };
            alarms += 1;
            if alarms >= MAX_ALARMS {
                return Err(MemoryError::NotSettling(alarms));
            }
            self.run_alarm(&next)?;
        }
    }

    /// The object whose alarm runs next. Virtual time jumps straight to work that is waiting
    /// out a backoff or a retry, but not to a timer (it fires once the clock has been moved to
    /// it, [`Memory::advance`]) nor to housekeeping (receipt pruning, due weeks later).
    fn next_due(&mut self, until: Option<Millis>) -> Option<String> {
        let mut alarms: Vec<(Millis, String)> = self
            .objects
            .iter()
            .filter_map(|(name, slot)| slot.alarm.map(|at| (at, name.clone())))
            .collect();
        alarms.sort();
        let mut waiting: Option<(Millis, String)> = None;
        for (at, name) in alarms {
            if at <= self.now {
                return Some(name);
            }
            let Ok(work) = self.slot(&name).and_then(Slot::work) else { continue };
            let next = work.lanes.iter().chain(&work.background).map(|(_, at)| *at);
            let push = self.objects.get(&name).and_then(Slot::follow_at);
            if let Some(next) = next.chain(push).min()
                && until.is_none_or(|until| next <= until)
                && waiting.as_ref().is_none_or(|(earliest, _)| next < *earliest)
            {
                waiting = Some((next, name));
            }
        }
        let (at, name) = waiting?;
        self.now = self.now.max(at);
        Some(name)
    }

    /// One background step of object `name` (an archive or refold transaction, an archive
    /// write or read), counted for [`Memory::crash_at`]. `None` if an injected crash struck: the
    /// object restarts, its memory lost and its storage kept, and its alarm runs again, as a
    /// platform retries an alarm whose isolate died.
    fn step<T>(
        &mut self,
        name: &str,
        run: impl FnOnce(&mut Self) -> Result<T, HostError>,
    ) -> Result<Option<T>, HostError> {
        let answer = self.try_step(run)?;
        if answer.is_none() {
            self.restart(name)?;
        }
        Ok(answer)
    }

    /// Count one call and lose its answer on a crash. Only domain objects need a restart:
    /// the vault coordinator and shards keep all their state in SQLite.
    fn try_step<T>(
        &mut self,
        run: impl FnOnce(&mut Self) -> Result<T, HostError>,
    ) -> Result<Option<T>, HostError> {
        let index = self.steps;
        self.steps += 1;
        let Some((_, crash)) = self.crash.filter(|(at, _)| *at == index) else {
            return run(self).map(Some);
        };
        self.crash = None;
        if crash == Crash::After {
            // Whatever it did stays done; whatever it answered is lost.
            let _ = run(self);
        }
        Ok(None)
    }

    /// A call to key object `holder` (a key's `get` or `forget`), one transaction, counted as a
    /// step for [`Memory::crash_at`]. A crash answers 503, as a key object that does not
    /// answer does on every platform, and whatever it did before dying stays done.
    fn key_call<T>(
        &mut self,
        holder: &str,
        call: impl Fn(&SqliteConn, &Object) -> Result<Applied<T>, HostError>,
    ) -> Result<T, HostError> {
        let answer = self.step(holder, |inner| inner.sealing_tx(holder, call))?;
        answer.ok_or_else(|| HostError::VaultUnavailable(format!("{holder} did not answer")))
    }

    /// The isolate hosting `name` dies: its memory is lost, its storage kept, and its alarm
    /// fires again.
    fn restart(&mut self, name: &str) -> Result<(), HostError> {
        let now = self.now;
        let limits = self.limits;
        let model = self.model.clone();
        let vault = self.vault.clone();
        let slot = self.slot(name)?;
        slot.rebuild(&model, limits, &vault)?;
        slot.alarm = Some(now);
        slot.next = None;
        Ok(())
    }

    /// Archive one segment if the object's archive job is due: plan, write, seal (or back off).
    fn run_archive(&mut self, name: &str) -> Result<(), HostError> {
        let now = self.now;
        let planned =
            self.step(name, |inner| inner.slot(name)?.tx(|db, o| o.plan_archive(db, now)))?;
        let Some(Some(plan)) = planned else {
            return Ok(());
        };
        let written = self.step(name, |inner| {
            let put = inner.archive.put(&plan.segment.key, plan.bytes.clone(), plan.sha256());
            Ok(projections::ready(put))
        })?;
        let Some(written) = written else {
            return Ok(());
        };
        self.step(name, |inner| {
            let slot = inner.slot(name)?;
            match written {
                Some(Ok(())) => slot.tx(|db, o| o.seal_segment(db, &plan.segment, now)),
                _ => slot.tx(|db, o| o.archive_failed(db, now)),
            }
        })?;
        Ok(())
    }

    /// Delete the archive keys `name` queued as garbage, while one is due: plan, delete, then
    /// remove its row (or back off), each a step. `false` if a crash ended the alarm.
    fn run_garbage(&mut self, name: &str) -> Result<bool, HostError> {
        let now = self.now;
        // No step (and no crash point) unless the job is due.
        let work = self.slot(name)?.work()?;
        if !work.background.iter().any(|(job, at)| job == GARBAGE && *at <= now) {
            return Ok(true);
        }
        loop {
            let planned =
                self.step(name, |inner| inner.slot(name)?.tx(|db, o| o.plan_garbage(db, now)))?;
            let Some(planned) = planned else { return Ok(false) };
            let Some(key) = planned else { return Ok(true) };
            let deleted =
                self.step(name, |inner| Ok(projections::ready(inner.archive.delete(&key))))?;
            let Some(deleted) = deleted else { return Ok(false) };
            let removed = self.step(name, |inner| {
                let slot = inner.slot(name)?;
                match deleted {
                    Some(Ok(())) => slot.tx(|db, o| o.collected(db, &key)),
                    _ => slot.tx(|db, o| o.garbage_failed(db, &key, now)),
                }
            })?;
            if removed.is_none() {
                return Ok(false);
            }
        }
    }

    /// The instance's rewrite, a step at a time while its job is due, at most
    /// [`Limits::refold_pages`] steps an alarm. `false` if a crash ended the alarm.
    fn run_rewrite(&mut self, name: &str) -> Result<bool, HostError> {
        let now = self.now;
        // No step (and no crash point) unless the job is due.
        let work = self.slot(name)?.work()?;
        if !work.background.iter().any(|(job, at)| job == REWRITE && *at <= now) {
            return Ok(true);
        }
        let mut keys = SealKeys::default();
        for _ in 0..self.limits.refold_pages.max(1) {
            // A page: fetching its segment and its keys first, then writing a new generation
            // and swapping it in, each a step of its own.
            let mut fetched: Option<Fetched> = None;
            let mut asked = false;
            loop {
                let step = self.step(name, |inner| {
                    let page = fetched.as_ref().map(|(segment, bytes)| (segment, bytes.as_deref()));
                    inner.rewrite_tx(name, page, &keys, now)
                });
                let step = match step {
                    Ok(None) => return Ok(false),
                    Ok(Some(step)) => step,
                    // A segment or the vault is unavailable: back off, as on Cloudflare.
                    Err(HostError::Archive(_) | HostError::VaultUnavailable(_)) => {
                        return self.rewrite_backs_off(name);
                    }
                    Err(HostError::Panicked(panic)) => return self.rewrite_panicked(name, &panic),
                    Err(error) => return Err(error),
                };
                match step {
                    RewriteStep::More => break,
                    RewriteStep::Idle | RewriteStep::Done => return Ok(true),
                    // Each fetch of keys is a key object's call, a step of its own. One that
                    // fails backs the job off, as an archive call does.
                    RewriteStep::Keys(_) if asked => return Ok(true),
                    RewriteStep::Keys(subjects) => match self.fetch_named(&subjects, true) {
                        Ok(given) => (keys, asked) = (given, true),
                        Err(HostError::VaultUnavailable(_)) => return self.rewrite_backs_off(name),
                        Err(error) => return Err(error),
                    },
                    // Asked for another segment right after one was given: carry on next page.
                    RewriteStep::Fetch(_) if fetched.is_some() => break,
                    RewriteStep::Fetch(segment) => {
                        let read = self.step(name, |inner| {
                            Ok(projections::ready(inner.archive.get(&segment.key)))
                        })?;
                        match read {
                            None => return Ok(false),
                            Some(Some(Ok(bytes))) => fetched = Some((segment, bytes)),
                            Some(_) => return self.rewrite_backs_off(name),
                        }
                    }
                    RewriteStep::Put(put) => {
                        let written = self.step(name, |inner| {
                            let put = inner.archive.put(
                                &put.segment.key,
                                put.bytes.clone(),
                                put.sha256(),
                            );
                            Ok(projections::ready(put))
                        })?;
                        let Some(written) = written else { return Ok(false) };
                        if !matches!(written, Some(Ok(()))) {
                            return self.rewrite_backs_off(name);
                        }
                        let swapped = self.step(name, |inner| {
                            inner.slot(name)?.tx(|db, o| o.rewrite_swap(db, &put, now))
                        })?;
                        if swapped.is_none() {
                            return Ok(false);
                        }
                        break;
                    }
                }
            }
        }
        Ok(true)
    }

    /// A step of a rewrite panicked: it ends failed, a step of its own. `false` if a crash
    /// ended the alarm.
    fn rewrite_panicked(&mut self, name: &str, panic: &str) -> Result<bool, HostError> {
        let now = self.now;
        let ended = self.step(name, |inner| {
            inner.slot(name)?.tx(|db, object| object.rewrite_panicked(db, panic, now))
        })?;
        Ok(ended.is_some())
    }

    /// A rewrite's read or write of the archive failed: its job backs off, a step of its own.
    /// `false` if a crash ended the alarm.
    fn rewrite_backs_off(&mut self, name: &str) -> Result<bool, HostError> {
        let now = self.now;
        let failed = self.step(name, |inner| {
            inner.slot(name)?.tx(|db, object| object.rewrite_retry_later(db, now))
        })?;
        Ok(failed.is_some())
    }

    /// The instance's compaction, a page at a time while its job is due, at most
    /// [`Limits::refold_pages`] pages an alarm, each transaction and call a step. `false` if a
    /// crash ended the alarm.
    fn run_compact(&mut self, name: &str) -> Result<bool, HostError> {
        let now = self.now;
        // No step (and no crash point) unless the job is due.
        let work = self.slot(name)?.work()?;
        if !work.background.iter().any(|(job, at)| job == COMPACT && *at <= now) {
            return Ok(true);
        }
        for _ in 0..self.limits.refold_pages.max(1) {
            let mut fetched: Option<Fetched> = None;
            let page = loop {
                let step = self.step(name, |inner| {
                    let page = fetched.as_ref().map(|(segment, bytes)| (segment, bytes.as_deref()));
                    inner.slot(name)?.tx(|db, object| object.compact_step(db, page, now))
                });
                match step {
                    Ok(None) => return Ok(false),
                    Ok(Some(CompactStep::Idle | CompactStep::Done)) => return Ok(true),
                    Ok(Some(CompactStep::More)) => break None,
                    Ok(Some(CompactStep::Keep(page))) => break Some(page),
                    // Asked for another segment right after one was given: carry on next page.
                    Ok(Some(CompactStep::Fetch(_))) if fetched.is_some() => break None,
                    Ok(Some(CompactStep::Fetch(segment))) => {
                        let read = self.step(name, |inner| {
                            Ok(projections::ready(inner.archive.get(&segment.key)))
                        })?;
                        match read {
                            None => return Ok(false),
                            Some(Some(Ok(bytes))) => fetched = Some((segment, bytes)),
                            Some(_) => {
                                return self.compact_backs_off(name, "the archive is down", None);
                            }
                        }
                    }
                    Err(error) => {
                        let failed = self.step(name, |inner| {
                            let slot = inner.slot(name)?;
                            slot.tx(|db, object| object.compact_failed(db, &error, now))
                        })?;
                        return Ok(failed.is_some());
                    }
                }
            };
            let Some(page) = page else { continue };
            let Some(kept) = self.step(name, |inner| Ok(inner.keep(&page)))? else {
                return Ok(false);
            };
            if let Err(KeepError(error)) = kept {
                return self.compact_backs_off(name, &error, Some(&page));
            }
            let removed = self.step(name, |inner| {
                inner.slot(name)?.tx(|db, object| object.compact_removed(db, &page, now))
            })?;
            match removed {
                None => return Ok(false),
                Some(CompactStep::Done) => return Ok(true),
                Some(_) => {}
            }
        }
        Ok(true)
    }

    /// A call a compaction's page needed failed: its job backs off, a step of its own. `false`
    /// if a crash ended the alarm.
    fn compact_backs_off(
        &mut self,
        name: &str,
        error: &str,
        page: Option<&RemovedPage>,
    ) -> Result<bool, HostError> {
        let now = self.now;
        let failed = self.step(name, |inner| {
            inner.slot(name)?.tx(|db, object| object.compact_retry_later(db, error, page, now))
        })?;
        Ok(failed.is_some())
    }

    /// Hand a page to the keeper [`Memory::with_handlers`] gave, or into memory's own record of
    /// what was removed. Its faults are those of target `keeper:{compaction}`.
    fn keep(&mut self, page: &RemovedPage) -> Result<(), KeepError> {
        let name = self.model.compaction(&page.stream.aggregate).map_or("", |kit| kit.name());
        let target = Target::Keeper(name.to_string()).to_string();
        if self.fails(&target) {
            return Err("injected fault: the keeper failed".into());
        }
        match self.handlers.clone() {
            Some(handlers) => {
                let model = self.model.clone();
                let kept = projections::ready(compaction::keep(&handlers, &model, page));
                kept.unwrap_or_else(|| {
                    Err("the keeper waited on something memory does not drive".into())
                })?;
            }
            None => {
                let kept = self.kept.entry(page.stream.to_string()).or_default();
                kept.extend(page.events.iter().map(|event| (event.seq, event.clone())));
            }
        }
        match self.loses_ack(&target) {
            true => Err("injected fault: acknowledgement lost".into()),
            false => Ok(()),
        }
    }

    /// One step of a compaction's job, for the explorer: what it continues with, if anything.
    fn compact_job_step(
        &mut self,
        name: &str,
        fetched: Option<Fetched>,
    ) -> Result<Option<Continuation>, HostError> {
        let now = self.now;
        let page = fetched.as_ref().map(|(segment, bytes)| (segment, bytes.as_deref()));
        Ok(match self.slot(name)?.tx(|db, object| object.compact_step(db, page, now)) {
            Ok(CompactStep::Fetch(_)) if fetched.is_some() => None,
            Ok(CompactStep::Fetch(segment)) => Some(Continuation::CompactFetch(segment)),
            Ok(CompactStep::Keep(page)) => Some(Continuation::CompactKeep(page)),
            Ok(CompactStep::Idle | CompactStep::More | CompactStep::Done) => None,
            Err(error) => {
                self.slot(name)?.tx(|db, object| object.compact_failed(db, &error, now))?;
                None
            }
        })
    }

    /// One transaction of a rewrite's job, journalling what it warns of.
    fn rewrite_tx(
        &mut self,
        name: &str,
        page: Option<(&SegmentRef, Option<&[u8]>)>,
        keys: &SealKeys,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        let step = self.sealing_tx(name, |db, object| object.rewrite_step(db, page, keys, now))?;
        self.journal_warnings(name)?;
        Ok(step)
    }

    /// One step of a rewrite's job, for the explorer: what it continues with, if anything.
    fn rewrite_job_step(
        &mut self,
        name: &str,
        keys: &SealKeys,
        fetched: Option<Fetched>,
    ) -> Result<Option<Continuation>, HostError> {
        let now = self.now;
        let page = fetched.as_ref().map(|(segment, bytes)| (segment, bytes.as_deref()));
        let step = self.rewrite_tx(name, page, keys, now);
        Ok(match step {
            Err(HostError::Archive(_) | HostError::VaultUnavailable(_)) => {
                self.slot(name)?.tx(|db, object| object.rewrite_retry_later(db, now))?;
                None
            }
            Err(HostError::Panicked(panic)) => {
                self.slot(name)?.tx(|db, object| object.rewrite_panicked(db, &panic, now))?;
                None
            }
            Err(error) => return Err(error),
            Ok(RewriteStep::Keys(subjects)) => Some(Continuation::RewriteKeys(subjects, fetched)),
            Ok(RewriteStep::Fetch(_)) if fetched.is_some() => None,
            Ok(RewriteStep::Fetch(segment)) => Some(Continuation::RewriteFetch(segment)),
            Ok(RewriteStep::Put(put)) => Some(Continuation::RewritePut(put)),
            Ok(RewriteStep::Idle | RewriteStep::More | RewriteStep::Done) => None,
        })
    }

    fn history(&mut self, name: &str) -> Result<Vec<HistoryEntry>, HostError> {
        let mut entries: Vec<HistoryEntry> = Vec::new();
        loop {
            let after = entries.last().map_or(0, |entry| entry.position);
            let slot = self.slot(name)?;
            let page =
                slot.tx(|db, object| object.history_page(db, after, 1_000).map(Applied::new))?;
            let more = match page {
                HistoryPage::Local(local) => local,
                HistoryPage::Archived(segment) => {
                    let bytes = projections::ready(self.archive.get(&segment.key))
                        .unwrap_or_else(|| Err(gesta_host::ArchiveError("would wait".into())))
                        .map_err(|e| HostError::Archive(e.to_string()))?;
                    let slot = self.slot(name)?;
                    slot.object.read_segment(&segment, bytes.as_deref(), after, usize::MAX)?
                }
            };
            if more.is_empty() {
                return Ok(entries);
            }
            entries.extend(more);
        }
    }

    /// Run `f`, which transacts on object `name`, and record in the oracle what it committed
    /// and staged, as following `input`.
    fn traced<T>(
        &mut self,
        name: &str,
        input: &Causes,
        f: impl FnOnce(&mut Self) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        let start = self.slot(name)?.trace_start();
        let result = f(self);
        if let Ok(slot) = self.slot(name) {
            let saga = slot.object.address().kind == ObjectKind::Saga;
            let traced = slot.trace_end(&start);
            self.oracle.record(name, saga, input, traced);
            self.journal_warnings(name)?;
        }
        result
    }

    /// Journal what the last transactions of `name` warned of, and the events it gave up.
    fn journal_warnings(&mut self, name: &str) -> Result<(), HostError> {
        let slot = self.slot(name)?;
        let (warnings, refused) = (slot.object.take_warnings(), slot.object.take_refused());
        let object = name.to_string();
        for reason in refused {
            self.journal.push(JournalEntry::Refused { object: object.clone(), reason });
        }
        if warnings.dropped_marks > 0 {
            let count = warnings.dropped_marks;
            self.journal.push(JournalEntry::MarksDropped { object: object.clone(), count });
        }
        if warnings.overdue > 0 {
            let count = warnings.overdue;
            self.journal.push(JournalEntry::ParkedTooLong { object: object.clone(), count });
        }
        if warnings.oversized_parts > 0 {
            let count = warnings.oversized_parts;
            self.journal.push(JournalEntry::OversizedParts { object: object.clone(), count });
        }
        if warnings.undecided > 0 {
            let count = warnings.undecided;
            self.journal.push(JournalEntry::RecallDropped { object, count });
        }
        Ok(())
    }

    /// One transaction of a merging key's job, journalling what it warns of.
    fn merge_tx(
        &mut self,
        name: &str,
        pulled: Option<&PullAnswer>,
        now: Millis,
    ) -> Result<MergeStep, HostError> {
        let step = self.slot(name)?.tx(|db, object| object.merge(db, pulled, now))?;
        self.journal_warnings(name)?;
        Ok(step)
    }

    /// Complete a drain of `name`, tracing the outcomes it stages for a saga: each follows the
    /// command it answers.
    fn complete(
        &mut self,
        name: &str,
        reports: &[LaneReport],
        now: Millis,
    ) -> Result<gesta_host::DrainSummary, HostError> {
        let slot = self.slot(name)?;
        let saga = slot.object.address().kind == ObjectKind::Saga;
        let mut answered = Vec::new();
        if saga {
            for report in reports {
                for id in &report.delivered {
                    let pending = !ints(
                        &slot.db,
                        "SELECT id FROM gesta_outbox WHERE id = ?1",
                        &[(*id).into()],
                    )
                    .is_empty();
                    if pending && report.outcomes.iter().any(|(answered, _)| answered == id) {
                        answered.push(*id);
                    }
                }
            }
        }
        let start = slot.trace_start();
        let summary = slot.tx(|db, object| object.complete_drain(db, reports, now))?;
        let staged = ints(
            &slot.db,
            "SELECT id FROM gesta_outbox WHERE id > ?1 AND lane = '~local' ORDER BY id",
            &[start.row.into()],
        );
        for (row, command) in staged.into_iter().zip(answered) {
            let causes = self.oracle.reply(name, command);
            self.oracle.stage(name, row, causes);
        }
        for report in reports {
            for id in &report.delivered {
                self.oracle.delivered(name, *id);
            }
        }
        self.journal_warnings(name)?;
        Ok(summary)
    }

    /// Read object `name`: a root asks the partitions `token` names first, and those of another
    /// revision. A refold it caused is told to its followers.
    fn read(&mut self, name: &str, token: Option<&Token>) -> Result<Snapshot, HostError> {
        self.ask_parts(name, token)?;
        let snapshot = self.slot(name)?.tx(|db, object| object.read(db).map(Applied::new))?;
        if !self.stepwise && self.slot(name)?.follow_moved() {
            self.tell(name)?;
        }
        Ok(snapshot)
    }

    fn run_alarm(&mut self, name: &str) -> Result<usize, HostError> {
        let now = self.now;
        let slot = self.slot(name)?;
        slot.alarm = None;
        let plan = slot.tx(|db, object| object.plan_drain(db, now))?;
        let reports: Vec<LaneReport> =
            plan.lanes.iter().map(|lane| self.deliver_lane(name, lane)).collect();
        let tracked = plan.lanes.iter().any(|lane| {
            lane.items.iter().any(|item| {
                is_lane_or_close_report(&item.message)
                    || matches!(
                        &item.message,
                        Message::Project { .. }
                            | Message::RewriteProject { .. }
                            | Message::Sink { .. }
                            | Message::RewriteSink { .. }
                            | Message::Recall { .. }
                            | Message::Skipped { projection: Some(_), .. }
                    )
            })
        });
        let summary = if tracked {
            let Some(summary) = self.step(name, |inner| inner.complete(name, &reports, now))?
            else {
                return Ok(0);
            };
            summary
        } else {
            self.complete(name, &reports, now)?
        };
        for dead in summary.dead {
            self.journal.push(JournalEntry::DeadLettered { from: name.to_string(), dead });
        }
        // A crash during the local steps, decisions, refold, discovery or merge ends the alarm
        // there.
        if self.run_local(name)?
            && self.run_decide(name)?
            && self.run_ask(name)?
            && self.run_refold(name)?
            && self.run_discover(name)?
            && self.run_merge(name)?
        {
            self.run_archive(name)?;
            if self.run_rewrite(name)? && self.run_compact(name)? && self.run_garbage(name)? {
                self.run_watch(name)?;
                self.tell(name)?;
            }
        }
        Ok(summary.delivered)
    }

    /// Local steps due, oldest first, at most [`Limits::rows_per_lane`] of them, each a step.
    /// `false` if a crash ended the alarm.
    fn run_local(&mut self, name: &str) -> Result<bool, HostError> {
        let now = self.now;
        for _ in 0..self.limits.rows_per_lane.max(1) {
            let due = self.slot(name)?.tx(|db, object| object.due_local(db, now).map(Applied::new));
            let Some(lane) = due?.into_iter().next() else { return Ok(true) };
            if self.step(name, |inner| inner.local_step(name, &lane))?.is_none() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// One local step of `name`'s lane `lane`, journaled; a failure is recorded as a platform
    /// records it, in a transaction of its own.
    fn local_step(&mut self, name: &str, lane: &str) -> Result<(), HostError> {
        let head = ints(
            &self.slot(name)?.db,
            "SELECT id FROM gesta_outbox WHERE lane = ?1 ORDER BY id LIMIT 1",
            &[lane.into()],
        );
        let input = head.first().map(|id| self.oracle.row(name, *id)).unwrap_or_default();
        self.traced(name, &input, |inner| inner.run_local_step(name, lane))
    }

    fn run_local_step(&mut self, name: &str, lane: &str) -> Result<(), HostError> {
        let now = self.now;
        match self.slot(name)?.tx(|db, object| object.run_local(db, lane, now)) {
            Ok(LocalStep::Handled { command, response }) => {
                let address = self.slot(name)?.object.address().clone();
                self.journal_response(name, &address, &command, &response, Origin::Timer)
            }
            Ok(LocalStep::Idle | LocalStep::Moved { .. } | LocalStep::Stepped) => Ok(()),
            Err(error) => {
                let failed =
                    |db: &SqliteConn, object: &Object| object.local_failed(db, lane, &error, now);
                if let Some(dead) = self.slot(name)?.tx(failed)? {
                    self.journal.push(JournalEntry::DeadLettered { from: name.to_string(), dead });
                }
                Ok(())
            }
        }
    }

    /// Discovery until it waits or is done, each page a step, and each archived segment read
    /// once, then kept while there are pages of it to route. `false` if a crash ended the alarm.
    fn run_discover(&mut self, name: &str) -> Result<bool, HostError> {
        let now = self.now;
        // No step (and no crash point) unless discovery is due.
        let work = self.slot(name)?.work()?;
        if !work.background.iter().any(|(job, at)| job == DISCOVER && *at <= now) {
            return Ok(true);
        }
        let mut fetched: Option<(SegmentRef, Option<Vec<u8>>)> = None;
        loop {
            let step = self.step(name, |inner| {
                let page = fetched.as_ref().map(|(segment, bytes)| (segment, bytes.as_deref()));
                inner.slot(name)?.tx(|db, object| object.discover(db, page, now))
            })?;
            match step {
                None => return Ok(false),
                Some(DiscoverStep::Fetch(segment)) => {
                    let read = self.step(name, |inner| {
                        Ok(projections::ready(inner.archive.get(&segment.key)))
                    })?;
                    let Some(read) = read else { return Ok(false) };
                    fetched = Some((segment, read.and_then(Result::ok).flatten()));
                }
                Some(DiscoverStep::More) => {}
                Some(DiscoverStep::Idle | DiscoverStep::Done | DiscoverStep::Waiting) => {
                    return Ok(true);
                }
            }
        }
    }

    /// The merge until it is done or waits, each transaction and each pull a step. `false` if a
    /// crash ended the alarm.
    fn run_merge(&mut self, name: &str) -> Result<bool, HostError> {
        let now = self.now;
        let work = self.slot(name)?.work()?;
        if !work.background.iter().any(|(job, at)| job == MERGE && *at <= now) {
            return Ok(true);
        }
        let mut pulled: Option<PullAnswer> = None;
        loop {
            let answer = pulled.take();
            let step = self.step(name, |inner| inner.merge_tx(name, answer.as_ref(), now))?;
            match step {
                None => return Ok(false),
                Some(MergeStep::Pull(request)) => {
                    let Some(answer) = self.step(name, |inner| inner.pull(&request))? else {
                        return Ok(false);
                    };
                    match answer {
                        Some(answer) => pulled = Some(answer),
                        None => {
                            self.slot(name)?.tx(|db, object| object.pull_failed(db, now))?;
                            return Ok(true);
                        }
                    }
                }
                Some(MergeStep::More) => {}
                Some(MergeStep::Idle | MergeStep::Done) => return Ok(true),
            }
        }
    }

    /// A merge key's pull, made at its source: `None` if an archived segment it needs cannot be
    /// read, the source is rewriting its history, or its build has no such view (the merge waits,
    /// as on Cloudflare).
    fn pull(&mut self, request: &PullRequest) -> Result<Option<PullAnswer>, HostError> {
        let source =
            Address::aggregate(request.source.aggregate.as_str(), request.source.id.as_str());
        let name = self.model.object_name(&source);
        let mut fetched: Option<(SegmentRef, Option<Vec<u8>>)> = None;
        loop {
            let read = fetched.as_ref().map(|(segment, bytes)| (segment, bytes.as_deref()));
            let step =
                self.slot(&name)?.tx(|db, object| object.pull(db, request, read).map(Applied::new));
            match step {
                Ok(PullStep::Answer(answer)) => return Ok(Some(answer)),
                Ok(PullStep::Fetch(segment)) => {
                    if fetched.as_ref().is_some_and(|(held, _)| *held == segment) {
                        return Ok(None);
                    }
                    let bytes = projections::ready(self.archive.get(&segment.key))
                        .and_then(Result::ok)
                        .flatten();
                    if bytes.is_none() {
                        return Ok(None);
                    }
                    fetched = Some((segment, bytes));
                }
                // A rewriting source answers when it is done, and one on a build without the view
                // once it moves: the merge waits, as it does for the archive.
                Err(
                    HostError::Archive(_)
                    | HostError::Rewriting { .. }
                    | HostError::UnknownTarget { .. },
                ) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
    }

    /// Up to [`Limits::refold_pages`] pages of a background refold. An archived page is two
    /// steps (the object names the segment, then folds it once fetched), counted as one page.
    /// `false` if a crash ended the alarm.
    fn run_refold(&mut self, name: &str) -> Result<bool, HostError> {
        let now = self.now;
        for _ in 0..self.limits.refold_pages.max(1) {
            let mut fetched: Option<(SegmentRef, Option<Vec<u8>>)> = None;
            loop {
                let step = self
                    .step(name, |inner| inner.slot(name)?.run_refold_step(fetched.as_ref(), now));
                let fetch = match step {
                    Ok(None) => return Ok(false),
                    Ok(Some(RefoldStep::Idle | RefoldStep::Done)) => return Ok(true),
                    Ok(Some(RefoldStep::More)) => break,
                    // Asked for another segment right after one was given: carry on next page.
                    Ok(Some(RefoldStep::Fetch(_))) if fetched.is_some() => break,
                    Ok(Some(RefoldStep::Fetch(segment))) => {
                        let read = self.step(name, |inner| {
                            Ok(projections::ready(inner.archive.get(&segment.key)))
                        })?;
                        let Some(read) = read else {
                            return Ok(false);
                        };
                        read.unwrap_or_else(|| Err(gesta_host::ArchiveError("would wait".into())))
                            .map(|bytes| (segment, bytes))
                            .map_err(|e| HostError::Archive(e.to_string()))
                    }
                    Err(error) => Err(error),
                };
                match fetch {
                    Ok(page) => fetched = Some(page),
                    // A page that could not be read (missing, corrupt): back off, as on Cloudflare.
                    Err(HostError::Archive(_)) => {
                        let failed = self.step(name, |inner| {
                            inner.slot(name)?.tx(|db, object| object.refold_failed(db, now))
                        })?;
                        return Ok(failed.is_some());
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(true)
    }

    // -----------------------------------------------------------------------------------------
    // Steps, for the explorer: an alarm cut into the pieces an isolate runs between awaits.
    // -----------------------------------------------------------------------------------------

    /// Every step enabled now, each with the time it fell due: per object, its continuation if
    /// it has one, else its first due job (a refold before archiving, as the alarm runs them);
    /// every lane whose head is due, local lanes (timers due, saga steps) included; and an
    /// upgrade if a rollout has not reached it yet. While any of those is enabled, firing the
    /// earliest pending timer early is one more ([`Step::Fire`]).
    pub(crate) fn enabled(&mut self) -> Result<Vec<(Step, Millis)>, HostError> {
        let now = self.now;
        let latest = self.model.clone();
        let mut steps = Vec::new();
        let mut earliest: Option<(Millis, String, String)> = None;
        for (name, slot) in &mut self.objects {
            if !Arc::ptr_eq(&slot.model, &latest) {
                steps.push((Step::Upgrade { object: name.clone() }, 0));
            }
            if let Some(next) = &slot.next {
                let job = next.job().to_string();
                steps.push((Step::Background { object: name.clone(), job }, 0));
            }
            let work = slot.work()?;
            for (to, at) in &work.lanes {
                if *at <= now {
                    steps.push((Step::Deliver { from: name.clone(), to: to.clone() }, *at));
                }
            }
            let (local, jobs): (Vec<_>, Vec<_>) =
                work.background.iter().partition(|(job, _)| job.starts_with('~'));
            for (lane, at) in local.into_iter().chain(&work.timers) {
                if *at <= now {
                    steps.push((Step::Background { object: name.clone(), job: lane.clone() }, *at));
                }
            }
            for (lane, at) in &work.timers {
                if *at > now && earliest.as_ref().is_none_or(|(first, ..)| *at < *first) {
                    earliest = Some((*at, name.clone(), lane.clone()));
                }
            }
            if slot.follow_due(now) {
                steps.push((Step::Background { object: name.clone(), job: FOLLOW.into() }, now));
            }
            if let Some(at) = slot.watch_at.filter(|at| *at <= now)
                && slot.watched()
            {
                steps.push((Step::Background { object: name.clone(), job: WATCH.into() }, at));
            }
            if slot.next.is_none() {
                let mut jobs: Vec<&(String, Millis)> =
                    jobs.into_iter().filter(|(_, at)| *at <= now).collect();
                jobs.sort_by_key(|(job, at)| (job_rank(job), *at));
                if let Some((job, at)) = jobs.first() {
                    steps.push((Step::Background { object: name.clone(), job: job.clone() }, *at));
                }
            }
        }
        if let Some((at, object, lane)) = earliest
            && !steps.is_empty()
        {
            steps.push((Step::Fire { object, lane }, at));
        }
        Ok(steps)
    }

    /// When the next step that is not enabled yet falls due (a backed-off lane, a job waiting
    /// out a retry, a timer), ignoring receipt pruning.
    pub(crate) fn next_at(&mut self) -> Result<Option<Millis>, HostError> {
        let now = self.now;
        let mut next: Option<Millis> = None;
        for slot in self.objects.values_mut() {
            let work = slot.work()?;
            let times =
                work.lanes.iter().chain(&work.background).chain(&work.timers).map(|(_, at)| *at);
            let times = times.chain(slot.follow_at());
            if let Some(at) = times.filter(|at| *at > now).min() {
                next = Some(next.map_or(at, |next| next.min(at)));
            }
        }
        Ok(next)
    }

    /// Take one step, with `fault` if given. A crash restarts the isolate: its memory (a job's
    /// continuation) is lost, its storage kept.
    pub(crate) fn run_step(&mut self, step: &Step, fault: Option<Fault>) -> Result<(), HostError> {
        match step {
            Step::Client => Ok(()),
            Step::Deliver { from, to } => self.deliver_step(from, to, fault),
            Step::Background { object, job } => {
                if fault == Some(Fault::CrashBefore) {
                    return self.restart(object);
                }
                self.forced = fault.filter(|fault| matches!(fault, Fault::Fail | Fault::LostAck));
                let ran = self.background_step(object, job);
                self.forced = None;
                ran?;
                if fault == Some(Fault::CrashAfter) {
                    self.restart(object)?;
                }
                Ok(())
            }
            Step::Fire { object, lane } => {
                let work = self.slot(object)?.work()?;
                if let Some((_, at)) = work.timers.iter().find(|(timer, _)| timer == lane) {
                    self.now = self.now.max(*at);
                }
                self.local_step(object, lane)
            }
            Step::Upgrade { object } => {
                let model = self.model.clone();
                let limits = self.limits;
                match host(model.clone(), object, limits, &self.vault) {
                    // It keeps its sockets, as a deploy on Cloudflare keeps them.
                    Ok(next) => {
                        let slot = self.slot(object)?;
                        slot.object = next;
                        slot.model = model;
                        slot.next = None;
                        slot.following = follow::Following::default();
                    }
                    // The new build no longer hosts it: orphaned, as on Cloudflare.
                    Err(_) => {
                        if let Some(mut slot) = self.objects.remove(object) {
                            slot.next = None;
                            slot.drop_connections();
                            slot.object.unload_vault();
                            self.orphans.insert(object.clone(), slot);
                        }
                    }
                }
                Ok(())
            }
        }
    }

    /// One lane: planned, delivered, completed. A crash after delivering loses the sender's
    /// record of it, so the lane is delivered again.
    fn deliver_step(
        &mut self,
        from: &str,
        to: &str,
        fault: Option<Fault>,
    ) -> Result<(), HostError> {
        let now = self.now;
        if fault == Some(Fault::CrashBefore) {
            return self.restart(from);
        }
        let lane = self.slot(from)?.tx(|db, object| object.plan_lane(db, now, to))?;
        let Some(lane) = lane else { return Ok(()) };
        self.forced = fault.filter(|fault| matches!(fault, Fault::Fail | Fault::LostAck));
        let report = self.deliver_lane(from, &lane);
        self.forced = None;
        if fault == Some(Fault::CrashAfter) {
            return self.restart(from);
        }
        let summary = self.complete(from, &[report], now)?;
        for dead in summary.dead {
            self.journal.push(JournalEntry::DeadLettered { from: from.to_string(), dead });
        }
        Ok(())
    }

    /// One transaction or archive call of `name`'s background work: its continuation, else
    /// the first step of `job`.
    fn background_step(&mut self, name: &str, job: &str) -> Result<(), HostError> {
        if job.starts_with('~') {
            return self.local_step(name, job);
        }
        if job == WATCH {
            return self.run_watch(name);
        }
        if job == FOLLOW {
            return self.tell(name).map(|_| ());
        }
        let now = self.now;
        let next = self.slot(name)?.next.take();
        if job == decide::DECIDE || job == decide::ASK {
            let next = self.decision_step(name, job, next)?;
            self.slot(name)?.next = next;
            return Ok(());
        }
        let next = match next {
            None => {
                if job == REFOLD {
                    match self.slot(name)?.run_refold_step(None, now)? {
                        RefoldStep::Fetch(segment) => Some(Continuation::RefoldFetch(segment)),
                        RefoldStep::Idle | RefoldStep::More | RefoldStep::Done => None,
                    }
                } else if job == DISCOVER {
                    match self.slot(name)?.tx(|db, object| object.discover(db, None, now))? {
                        DiscoverStep::Fetch(segment) => Some(Continuation::DiscoverFetch(segment)),
                        _ => None,
                    }
                } else if job == RELEASE {
                    self.slot(name)?.tx(|db, object| object.release_job(db, now))?;
                    self.journal_warnings(name)?;
                    None
                } else if job == MERGE {
                    match self.merge_tx(name, None, now)? {
                        MergeStep::Pull(request) => Some(Continuation::MergePull(request)),
                        _ => None,
                    }
                } else if job == REWRITE {
                    self.rewrite_job_step(name, &SealKeys::default(), None)?
                } else if job == COMPACT {
                    self.compact_job_step(name, None)?
                } else if job == GARBAGE {
                    self.slot(name)?
                        .tx(|db, object| object.plan_garbage(db, now))?
                        .map(Continuation::GarbageDelete)
                } else {
                    self.slot(name)?
                        .tx(|db, object| object.plan_archive(db, now))?
                        .map(Continuation::ArchivePut)
                }
            }
            Some(Continuation::RefoldFetch(segment)) => {
                let read = projections::ready(self.archive.get(&segment.key))
                    .unwrap_or_else(|| Err(ArchiveError("would wait".into())))
                    .map_err(|error| error.to_string());
                Some(Continuation::RefoldFold(segment, read))
            }
            Some(Continuation::RefoldFold(segment, Ok(bytes))) => {
                let fetched = (segment, bytes);
                match self.slot(name)?.run_refold_step(Some(&fetched), now)? {
                    RefoldStep::Fetch(segment) => Some(Continuation::RefoldFetch(segment)),
                    RefoldStep::Idle | RefoldStep::More | RefoldStep::Done => None,
                }
            }
            // A page that could not be read (missing, corrupt): back off, as on Cloudflare.
            Some(Continuation::RefoldFold(_, Err(_))) => {
                self.slot(name)?.tx(|db, object| object.refold_failed(db, now))?;
                None
            }
            // A key object that does not answer: the job stays due, and asks again.
            Some(Continuation::RewriteKeys(subjects, fetched)) => {
                match self.fetch_named(&subjects, true) {
                    Ok(keys) => Some(Continuation::RewriteWith(keys, fetched)),
                    Err(HostError::VaultUnavailable(_)) => {
                        self.slot(name)?.tx(|db, object| object.rewrite_retry_later(db, now))?;
                        None
                    }
                    Err(error) => return Err(error),
                }
            }
            Some(Continuation::RewriteWith(keys, fetched)) => {
                match self.rewrite_job_step(name, &keys, fetched)? {
                    // Keys asked again with keys in hand: the job stays due.
                    Some(Continuation::RewriteKeys(..)) => None,
                    next => next,
                }
            }
            Some(Continuation::RewriteFetch(segment)) => {
                match projections::ready(self.archive.get(&segment.key)) {
                    Some(Ok(bytes)) => {
                        Some(Continuation::RewriteWith(SealKeys::default(), Some((segment, bytes))))
                    }
                    _ => {
                        self.slot(name)?.tx(|db, object| object.rewrite_retry_later(db, now))?;
                        None
                    }
                }
            }
            Some(Continuation::RewritePut(put)) => {
                let written = projections::ready(self.archive.put(
                    &put.segment.key,
                    put.bytes.clone(),
                    put.sha256(),
                ));
                Some(Continuation::RewriteSwap(put, matches!(written, Some(Ok(())))))
            }
            Some(Continuation::RewriteSwap(put, true)) => {
                self.slot(name)?.tx(|db, object| object.rewrite_swap(db, &put, now))?;
                None
            }
            Some(Continuation::RewriteSwap(_, false)) => {
                self.slot(name)?.tx(|db, object| object.rewrite_retry_later(db, now))?;
                None
            }
            Some(Continuation::CompactFetch(segment)) => {
                let read = projections::ready(self.archive.get(&segment.key))
                    .unwrap_or_else(|| Err(ArchiveError("would wait".into())))
                    .map_err(|error| error.to_string());
                Some(Continuation::CompactWith(segment, read))
            }
            Some(Continuation::CompactWith(segment, Ok(bytes))) => {
                self.compact_job_step(name, Some((segment, bytes)))?
            }
            Some(Continuation::CompactKeep(page)) => {
                let kept = self.keep(&page);
                Some(Continuation::CompactRemove(page, kept))
            }
            Some(Continuation::CompactRemove(page, Ok(()))) => {
                self.slot(name)?.tx(|db, object| object.compact_removed(db, &page, now))?;
                None
            }
            Some(Continuation::CompactWith(_, Err(error))) => {
                self.slot(name)?
                    .tx(|db, object| object.compact_retry_later(db, &error, None, now))?;
                None
            }
            Some(Continuation::CompactRemove(page, Err(KeepError(error)))) => {
                self.slot(name)?
                    .tx(|db, object| object.compact_retry_later(db, &error, Some(&page), now))?;
                None
            }
            Some(Continuation::DiscoverFetch(segment)) => {
                let read = projections::ready(self.archive.get(&segment.key));
                Some(Continuation::DiscoverRoute(segment, read.and_then(Result::ok).flatten()))
            }
            Some(Continuation::DiscoverRoute(segment, bytes)) => {
                let fetched = Some((&segment, bytes.as_deref()));
                match self.slot(name)?.tx(|db, object| object.discover(db, fetched, now))? {
                    DiscoverStep::Fetch(segment) => Some(Continuation::DiscoverFetch(segment)),
                    DiscoverStep::More => Some(Continuation::DiscoverRoute(segment, bytes)),
                    _ => None,
                }
            }
            Some(Continuation::MergePull(request)) => match self.pull(&request)? {
                Some(answer) => Some(Continuation::MergeApply(answer)),
                None => {
                    self.slot(name)?.tx(|db, object| object.pull_failed(db, now))?;
                    None
                }
            },
            Some(Continuation::MergeApply(answer)) => {
                match self.merge_tx(name, Some(&answer), now)? {
                    MergeStep::Pull(request) => Some(Continuation::MergePull(request)),
                    _ => None,
                }
            }
            Some(Continuation::ArchivePut(plan)) => {
                let put = self.archive.put(&plan.segment.key, plan.bytes.clone(), plan.sha256());
                let written = projections::ready(put).is_some_and(|written| written.is_ok());
                Some(Continuation::ArchiveSeal(plan, written))
            }
            Some(Continuation::ArchiveSeal(plan, written)) => {
                let slot = self.slot(name)?;
                if written {
                    slot.tx(|db, object| object.seal_segment(db, &plan.segment, now))?;
                } else {
                    slot.tx(|db, object| object.archive_failed(db, now))?;
                }
                None
            }
            Some(Continuation::GarbageDelete(key)) => {
                let deleted = projections::ready(self.archive.delete(&key));
                Some(Continuation::GarbageCollect(key, deleted.is_some_and(|done| done.is_ok())))
            }
            Some(Continuation::GarbageCollect(key, deleted)) => {
                let slot = self.slot(name)?;
                if deleted {
                    slot.tx(|db, object| object.collected(db, &key))?;
                } else {
                    slot.tx(|db, object| object.garbage_failed(db, &key, now))?;
                }
                None
            }
            Some(
                next @ (Continuation::DecidePrepare(..)
                | Continuation::DecideFinish(..)
                | Continuation::AskPrimary { .. }
                | Continuation::AskAnswer { .. }),
            ) => self.decision_step(name, next.job(), Some(next))?,
        };
        self.slot(name)?.next = next;
        Ok(())
    }

    /// The in-memory transport: deliver a lane's messages in order, one transaction each.
    fn deliver_lane(&mut self, from: &str, lane: &Lane) -> LaneReport {
        let model = self.objects.get(from).map_or_else(|| self.model.clone(), |s| s.model.clone());
        match model.parse_target(&lane.target) {
            Some(Target::Object(_)) => {
                let report = self.deliver_to_object(from, lane);
                // The key tells its followers before it answers.
                match self.stepwise || self.tell(&lane.target).unwrap_or(true) {
                    true => report,
                    false => LaneReport::failed(lane, "crash during a push".to_string(), true),
                }
            }
            Some(Target::Binding { kind: BindingKind::Queue, name }) => {
                self.deliver_to_queue(from, &name, lane)
            }
            Some(Target::Binding { kind: BindingKind::Sql(Dialect::Sqlite), name }) => {
                let schema = Schema { dialect: Dialect::Sqlite, setup: model.setup(&name) };
                self.deliver_to_d1(&name, &schema, lane)
            }
            Some(Target::Binding { kind: BindingKind::Sql(Dialect::Postgres), name }) => {
                let schema = Schema { dialect: Dialect::Postgres, setup: model.setup(&name) };
                self.deliver_to_postgres(&name, &schema, lane)
            }
            Some(Target::Sink(_)) => self.deliver_to_sink(&model, lane),
            Some(Target::Keeper(_)) => self.deliver_to_keeper(&model, lane),
            _ => LaneReport::failed(lane, format!("unknown target {}", lane.target), false),
        }
    }

    fn database(&mut self, name: &str) -> Result<&FakeD1, MemoryError> {
        match self.databases.entry(name.to_string()) {
            btree_map::Entry::Occupied(entry) => Ok(entry.into_mut()),
            btree_map::Entry::Vacant(entry) => {
                let db = FakeD1::new()
                    .map_err(|error| MemoryError::Database { database: name.into(), error })?;
                Ok(entry.insert(db))
            }
        }
    }

    /// The same code the Durable Object host runs, against an in-memory SQLite database.
    fn deliver_to_d1(&mut self, name: &str, schema: &Schema<'_>, lane: &Lane) -> LaneReport {
        if self.fails(&lane.target) {
            return LaneReport::failed(lane, "injected fault: delivery failed", true);
        }
        let report = match self.database(name) {
            Ok(db) => {
                projections::ready(projections::apply_lane(db, schema, lane)).unwrap_or_else(|| {
                    LaneReport::failed(lane, "the in-memory database cannot wait", false)
                })
            }
            Err(error) => LaneReport::failed(lane, error.to_string(), true),
        };
        if report.failure.is_none() && self.loses_ack(&lane.target) {
            return LaneReport::failed(lane, "injected fault: acknowledgement lost", true);
        }
        report
    }

    /// The same code the Worker runs over Hyperdrive, against a database of the test Postgres
    /// server (the `postgres` feature).
    fn deliver_to_postgres(&mut self, name: &str, schema: &Schema<'_>, lane: &Lane) -> LaneReport {
        if self.fails(&lane.target) {
            return LaneReport::failed(lane, "injected fault: delivery failed", true);
        }
        #[cfg(feature = "postgres")]
        let report = match self.postgres(name) {
            Ok(db) => {
                projections::ready(projections::apply_lane(db, schema, lane)).unwrap_or_else(|| {
                    LaneReport::failed(lane, "the Postgres connection cannot wait", false)
                })
            }
            Err(error) => LaneReport::failed(lane, error.to_string(), false),
        };
        #[cfg(not(feature = "postgres"))]
        let report = {
            let _ = (name, schema);
            let error =
                "memory runs Postgres projections only with gesta-memory's `postgres` feature";
            LaneReport::failed(lane, error, false)
        };
        if report.failure.is_none() && self.loses_ack(&lane.target) {
            return LaneReport::failed(lane, "injected fault: acknowledgement lost", true);
        }
        report
    }

    #[cfg(feature = "postgres")]
    fn postgres(&mut self, name: &str) -> Result<&crate::postgres::PgDatabase, MemoryError> {
        let store = match self.postgres.entry(name.to_string()) {
            btree_map::Entry::Occupied(entry) => entry.into_mut(),
            btree_map::Entry::Vacant(entry) => {
                let made = crate::postgres::TestDatabase::new()
                    .and_then(|database| {
                        Ok(PgStore { db: database.connect()?, _database: database })
                    })
                    .map_err(|error| MemoryError::Database { database: name.into(), error })?;
                entry.insert(made)
            }
        };
        Ok(&store.db)
    }

    /// Whether binding `name` is a Postgres database.
    fn is_postgres(&self, name: &str) -> bool {
        self.model
            .bindings()
            .iter()
            .any(|b| b.name == name && b.kind == BindingKind::Sql(Dialect::Postgres))
    }

    /// A handler projection's lane, to the handlers [`Memory::with_handlers`] gave, or into
    /// memory's own record of it. A handler must finish without waiting on anything memory does
    /// not drive.
    fn deliver_to_sink(&mut self, model: &Model, lane: &Lane) -> LaneReport {
        if self.fails(&lane.target) {
            return LaneReport::failed(lane, "injected fault: delivery failed", true);
        }
        let Some(handlers) = self.handlers.clone() else {
            let report = self.record_sink(model, lane);
            if report.failure.is_none() && self.loses_ack(&lane.target) {
                return LaneReport::failed(lane, "injected fault: acknowledgement lost", true);
            }
            return report;
        };
        let Some(report) = projections::ready(handlers::deliver(&handlers, model, lane)) else {
            let error = "the handler waited on something memory does not drive";
            return LaneReport::failed(lane, error, true);
        };
        if report.failure.is_none() && self.loses_ack(&lane.target) {
            return LaneReport::failed(lane, "injected fault: acknowledgement lost", true);
        }
        report
    }

    /// A keeper's lane, to the keeper [`Memory::with_handlers`] gave, or memory's own record.
    fn deliver_to_keeper(&mut self, model: &Model, lane: &Lane) -> LaneReport {
        // As on Cloudflare, an injected fault is a plain failure, and counts an attempt.
        if self.fails(&lane.target) {
            return LaneReport::failed(lane, "injected fault: the keeper failed", true);
        }
        let report = match self.handlers.clone() {
            Some(handlers) => projections::ready(compaction::deliver(&handlers, model, lane))
                .unwrap_or_else(|| {
                    let error = "the keeper waited on something memory does not drive";
                    LaneReport::unavailable(lane, error)
                }),
            None => {
                for item in &lane.items {
                    if let Message::Recall { source, rewrite, name, input, through, .. } =
                        &item.message
                        && self.first_recall(&lane.target, source, rewrite)
                    {
                        let kept = self.kept.entry(source.to_string()).or_default();
                        kept.retain(|seq, event| {
                            *seq > *through || recall_kept(model, name, input, event)
                        });
                    }
                }
                let applied = || ItemOutcome::Delivered { note: Note::Applied };
                LaneReport::from_outcomes(
                    lane,
                    &lane.items.iter().map(|_| applied()).collect::<Vec<_>>(),
                )
            }
        };
        if report.failure.is_none() && self.loses_ack(&lane.target) {
            return LaneReport::failed(lane, "injected fault: acknowledgement lost", true);
        }
        report
    }

    /// Whether memory's own record in `lane` has yet to apply `rewrite` to `source`'s events.
    fn first_recall(&mut self, lane: &str, source: &StreamId, rewrite: &str) -> bool {
        self.recalled.insert((lane.to_string(), source.to_string(), rewrite.to_string()))
    }

    /// Keep a handler projection's lane in `sinks`, as a store that dedupes by key would: an
    /// entry once, a rewrite replacing or removing it. Events arrive upcast, as a handler's do.
    fn record_sink(&mut self, model: &Model, lane: &Lane) -> LaneReport {
        let mut outcomes = Vec::with_capacity(lane.items.len());
        for item in &lane.items {
            if let Message::Recall { source, rewrite, name, input, through, .. } = &item.message {
                outcomes.push(ItemOutcome::Delivered { note: Note::Applied });
                if !self.first_recall(&lane.target, source, rewrite) {
                    continue;
                }
                let projection = lane.target.strip_prefix("sink:").unwrap_or(&lane.target);
                let entries = self.sinks.entry(projection.to_string()).or_default();
                entries.retain(|_, sunk| {
                    if sunk.entry.stream != *source || sunk.entry.seq > *through {
                        return true;
                    }
                    let kept = recall_kept(model, name, input, &mut sunk.event);
                    sunk.entry.kind.clone_from(&sunk.event.kind);
                    sunk.entry.event.clone_from(&sunk.event.payload);
                    kept
                });
                continue;
            }
            let (projection, source, event, removed) = match &item.message {
                Message::Sink { event, .. } if event.kind == gesta_core::DROPPED_KIND => {
                    outcomes.push(ItemOutcome::Delivered { note: Note::Applied });
                    continue;
                }
                Message::Sink { projection, source, event } => (projection, source, event, false),
                Message::RewriteSink { projection, source, old, new, .. } => {
                    (projection, source, new.as_ref().unwrap_or(old), new.is_none())
                }
                _ => {
                    let error = format!("a {} lane holds a message it cannot send", lane.target);
                    outcomes.push(ItemOutcome::failed(error, false));
                    break;
                }
            };
            let key = format!("{projection}/{source}/{}", event.seq);
            let entries = self.sinks.entry(projection.clone()).or_default();
            if removed {
                entries.remove(&key);
                outcomes.push(ItemOutcome::Delivered { note: Note::Applied });
                continue;
            }
            let upcast = model
                .aggregate(source.aggregate.as_str())
                .map(|kit| kit.upcast(event.clone()).map_err(|error| error.to_string()))
                .unwrap_or_else(|| Err(format!("no aggregate {}", source.aggregate)));
            let event = match upcast {
                Ok(event) => event,
                Err(error) => {
                    let error = format!("event {} of {source} does not decode: {error}", event.seq);
                    outcomes.push(ItemOutcome::failed(error, true));
                    break;
                }
            };
            let entry = SinkEntry {
                key: key.clone(),
                stream: source.clone(),
                seq: event.seq,
                kind: event.kind.clone(),
                event: event.payload.clone(),
            };
            let rewrite = matches!(item.message, Message::RewriteSink { .. });
            match entries.entry(key) {
                btree_map::Entry::Occupied(mut held) if rewrite => {
                    let held = held.get_mut();
                    (held.entry, held.event) = (entry, event);
                }
                btree_map::Entry::Occupied(_) => {}
                // A rewrite of an entry never written writes nothing: the store never held it.
                btree_map::Entry::Vacant(_) if rewrite => {}
                btree_map::Entry::Vacant(slot) => {
                    slot.insert(Sunk { order: self.next_sink, entry, event });
                    self.next_sink += 1;
                }
            }
            outcomes.push(ItemOutcome::Delivered { note: Note::Applied });
        }
        LaneReport::from_outcomes(lane, &outcomes)
    }

    /// Queues accept a batch whole: like `sendBatch`, all of it or (a fault) none of it.
    fn deliver_to_queue(&mut self, from: &str, queue: &str, lane: &Lane) -> LaneReport {
        if self.fails(&lane.target) {
            return LaneReport::failed(lane, "injected fault: delivery failed", true);
        }
        let mut outcomes = Vec::with_capacity(lane.items.len());
        for item in &lane.items {
            let Message::Enqueue { id, body, correlation_id } = &item.message else {
                return LaneReport::failed(lane, "a queue takes only enqueued messages", false);
            };
            let message = Queued {
                id: id.clone(),
                body: body.clone(),
                correlation_id: correlation_id.clone(),
            };
            self.queues.entry(queue.to_string()).or_default().push(message.clone());
            self.journal.push(JournalEntry::Enqueued {
                queue: queue.to_string(),
                message,
                from: from.to_string(),
            });
            outcomes.push(ItemOutcome::Delivered { note: Note::Sent });
        }
        if self.loses_ack(&lane.target) {
            return LaneReport::failed(lane, "injected fault: acknowledgement lost", true);
        }
        LaneReport::from_outcomes(lane, &outcomes)
    }

    /// Deliver `lane` to a view key in one transaction, as the Worker does. The first item
    /// struck by a failed delivery ends the batch; one whose acknowledgement is lost, and those
    /// after it, were applied all the same, and come again. `None` if an item failed: nothing was
    /// applied.
    fn deliver_batch(&mut self, lane: &Lane, now: Millis) -> Option<LaneReport> {
        let mut sent = 0;
        while sent < lane.items.len() && !self.fails(&lane.target) {
            sent += 1;
        }
        let messages: Vec<Message> =
            lane.items.iter().take(sent).map(|item| item.message.clone()).collect();
        let received = self.traced(&lane.target, &Causes::new(), |inner| {
            inner.slot(&lane.target)?.tx(|db, object| object.receive_batch(db, &messages, now))
        });
        let mut outcomes = Vec::with_capacity(lane.items.len());
        for note in received.ok()? {
            if self.loses_ack(&lane.target) {
                outcomes.push(ItemOutcome::failed("injected fault: acknowledgement lost", true));
                return Some(LaneReport::from_outcomes(lane, &outcomes));
            }
            outcomes.push(ItemOutcome::from_note(note));
        }
        if sent < lane.items.len() {
            outcomes.push(ItemOutcome::failed("injected fault: delivery failed", true));
        }
        Some(LaneReport::from_outcomes(lane, &outcomes))
    }

    /// How `object` answers `message`, which failed there with `error`. The journal keeps what the
    /// answer leaves out, as a Worker's log does.
    fn refused(&mut self, object: &str, message: &Message, error: &HostError) -> ItemOutcome {
        let refusal = match self.slot(object) {
            Ok(slot) => slot.object.refusal(message, error),
            Err(error) => return ItemOutcome::from_error(&error),
        };
        if let Some(reason) = refusal.withheld {
            self.journal.push(JournalEntry::Refused { object: object.to_string(), reason });
        }
        refusal.outcome
    }

    fn deliver_to_object(&mut self, from: &str, lane: &Lane) -> LaneReport {
        let now = self.clock(&lane.target);
        let overloaded = self.faults.overloaded;
        if self.aimed(&lane.target) && self.roll(overloaded) {
            return LaneReport::unavailable(lane, "injected fault: the target is overloaded");
        }
        if let Err(HostError::UnknownObject(name)) = self.slot(&lane.target) {
            return LaneReport::from_outcomes(lane, &[ItemOutcome::not_hosted(&name)]);
        }
        if lane.items.len() > 1
            && self.slot(&lane.target).is_ok_and(|slot| slot.object.takes_batches())
            && let Some(report) = self.deliver_batch(lane, now)
        {
            return report;
        }
        let mut outcomes = Vec::with_capacity(lane.items.len());
        for item in &lane.items {
            if self.fails(&lane.target) {
                outcomes.push(ItemOutcome::failed("injected fault: delivery failed", true));
                break;
            }
            let input = match &item.message {
                Message::Command { .. } | Message::Decide { .. } => self.oracle.row(from, item.id),
                Message::Event { source, event, .. } => {
                    self.oracle.through(&(source.to_string(), event.seq))
                }
                // A participant's part is caused by what its decision's request followed.
                Message::Decided { tx, .. } => {
                    self.decision_causes.get(tx).cloned().unwrap_or_default()
                }
                _ => Causes::new(),
            };
            let received = match &item.message {
                Message::Decide { decision, payload, meta } => {
                    self.deliver_decide(&lane.target, decision, payload, meta, &input)
                }
                message @ Message::Decided { tx, .. } => {
                    self.recording(&lane.target, tx, |inner| {
                        inner.traced(&lane.target, &input, |inner| {
                            inner.slot(&lane.target).and_then(|slot| {
                                slot.tx(|db, object| object.receive(db, message, now))
                            })
                        })
                    })
                }
                message => self.traced(&lane.target, &input, |inner| {
                    let receive = |inner: &mut Self| {
                        inner.slot(&lane.target)?.tx(|db, object| object.receive(db, message, now))
                    };
                    if is_lane_or_close_report(message) {
                        inner.step(&lane.target, receive)?.ok_or_else(|| HostError::Unreachable {
                            object: lane.target.clone(),
                            error: "crash during delivery".into(),
                        })
                    } else {
                        receive(inner)
                    }
                }),
            };
            let note = match received {
                Ok(note) => note,
                Err(error) => {
                    outcomes.push(self.refused(&lane.target, &item.message, &error));
                    break;
                }
            };
            match &note {
                Note::Accepted { receipt } => {
                    let address = self.slot(&lane.target).map(|slot| slot.object.address().clone());
                    let mut reply = input;
                    // A decision's receipt lists every part; a command's is its own.
                    let mut parts: Vec<(String, u64, u64)> = receipt
                        .parts
                        .iter()
                        .map(|part| (part.stream.to_string(), part.version, part.events))
                        .collect();
                    if let (true, Ok(address)) = (parts.is_empty(), address) {
                        let stream = StreamId::new(&address.name, &address.key).to_string();
                        parts.push((stream, receipt.version, receipt.events));
                    }
                    for (stream, version, events) in parts {
                        let first = version.saturating_sub(events) + 1;
                        reply.extend((first..=version).map(|seq| (stream.clone(), seq)));
                    }
                    self.oracle.answered(from, item.id, reply);
                }
                Note::Rejected { .. } => self.oracle.answered(from, item.id, input),
                _ => {}
            }
            if let Err(error) = self.journal_note(from, &lane.target, &item.message, &note) {
                outcomes.push(ItemOutcome::failed(error.to_string(), true));
                break;
            }
            if self.loses_ack(&lane.target) {
                outcomes.push(ItemOutcome::failed("injected fault: acknowledgement lost", true));
                break;
            }
            let outcome = ItemOutcome::from_note(note);
            let running = !matches!(outcome, ItemOutcome::Delivered { .. });
            outcomes.push(outcome);
            if running {
                break;
            }
        }
        LaneReport::from_outcomes(lane, &outcomes)
    }

    fn journal_note(
        &mut self,
        from: &str,
        target: &str,
        message: &Message,
        note: &Note,
    ) -> Result<(), HostError> {
        let origin = Origin::Delivery { from: from.to_string() };
        let Message::Command { command, .. } = message else { return Ok(()) };
        let address = self.slot(target)?.object.address().clone();
        let response = match note {
            Note::Accepted { receipt } => CommandResponse::Accepted { receipt: receipt.clone() },
            Note::Rejected { rejection, .. } => {
                CommandResponse::Rejected { rejection: rejection.clone() }
            }
            Note::Applied
            | Note::Duplicate
            | Note::Parked
            | Note::Sent
            | Note::Answered { .. }
            | Note::Rewrote { .. }
            | Note::RewriteFailed { .. }
            | Note::Running { .. } => return Ok(()),
        };
        self.journal_response(target, &address, command, &response, origin)
    }
}

/// An in-process platform. Single-threaded and deterministic: the same calls with the same
/// [`Faults`] seed produce the same journal.
pub struct Memory {
    inner: RefCell<Inner>,
}

impl Memory {
    pub fn new(model: Model) -> Self {
        Self::shared(Arc::new(model))
    }

    pub fn shared(model: Arc<Model>) -> Self {
        let vault = memory_vault(&model);
        Self {
            inner: RefCell::new(Inner {
                objects: BTreeMap::new(),
                now: EPOCH,
                limits: Limits::default(),
                faults: Faults::default(),
                fault_targets: Vec::new(),
                rng: 0,
                orphans: BTreeMap::new(),
                journal: Vec::new(),
                queues: BTreeMap::new(),
                databases: BTreeMap::new(),
                #[cfg(feature = "postgres")]
                postgres: BTreeMap::new(),
                skew: BTreeMap::new(),
                archive: MemoryArchive::default(),
                steps: 0,
                crash: None,
                forced: None,
                oracle: Oracle::default(),
                rotation: rotation::Index::new(&model, vault.as_deref()),
                vault,
                key_cache: KeyCache::new(Limits::default().key_cache, KEY_CACHE_CAPACITY),
                stepwise: false,
                decision_causes: BTreeMap::new(),
                next_socket: 0,
                held: Vec::new(),
                token_keys: TokenKeys::for_tests(),
                handlers: None,
                kept: BTreeMap::new(),
                recalled: BTreeSet::new(),
                sinks: BTreeMap::new(),
                next_sink: 0,
                model,
            }),
        }
    }

    /// Sign and verify consistency tokens with `keys` instead of the reproducible
    /// [`TokenKeys::for_tests`] key. The vault uses separate keys.
    pub fn with_token_keys(self, keys: TokenKeys) -> Self {
        self.set_token_keys(keys);
        self
    }

    /// Change the active signer and the keys accepted for verification. Resending a command
    /// signs its stored receipt with the active key, even after retiring the original signer.
    pub fn set_token_keys(&self, keys: TokenKeys) {
        self.inner.borrow_mut().token_keys = keys;
    }

    pub(crate) fn verify_token(&self, token: &Token) -> Result<Token, HostError> {
        let inner = self.inner.borrow();
        inner.token_keys.verify(inner.model.name(), token)
    }

    /// Hand memory the model's handler projections' implementations, and its compactions'
    /// keepers. Refused when the set misses one the model declares.
    pub fn with_handlers(self, handlers: Handlers) -> Result<Self, String> {
        handlers.check(&self.model())?;
        self.inner.borrow_mut().handlers = Some(Rc::new(handlers));
        Ok(self)
    }

    /// What handler projection `projection` holds, when memory was given no handlers
    /// ([`Memory::with_handlers`]): each entry once, by its key, in the order it first arrived.
    /// A rewrite replaced its entry's event, or removed the entry when it dropped or deleted it.
    /// Memory accepts every call, failing only where [`Faults`] say.
    pub fn sink(&self, projection: &str) -> Vec<SinkEntry> {
        let inner = self.inner.borrow();
        let mut entries: Vec<&Sunk> =
            inner.sinks.get(projection).into_iter().flat_map(BTreeMap::values).collect();
        entries.sort_by_key(|sunk| sunk.order);
        entries.into_iter().map(|sunk| sunk.entry.clone()).collect()
    }

    /// The events `stream`'s compactions have removed, as stored, when memory was given no
    /// handlers ([`Memory::with_handlers`]). Memory keeps every page, failing only where
    /// [`Faults`] say (target `keeper:{compaction}`), and applies a rewrite or a delete of the
    /// instance to what it holds.
    pub fn kept(&self, stream: &StreamId) -> Vec<StoredEvent> {
        let inner = self.inner.borrow();
        inner.kept.get(&stream.to_string()).into_iter().flat_map(|e| e.values().cloned()).collect()
    }

    /// Give the entry that stopped `projection`'s lane at `stream` fresh attempts, and drop its
    /// dead letter. [`HostError::NotStopped`] if the lane is not stopped.
    pub fn replay(&self, projection: &str, stream: &StreamId) -> Result<(), HostError> {
        self.resume(projection, stream, Resume::Replay)
    }

    /// Drop the entry that stopped `projection`'s lane at `stream` (its dead letter stays), and
    /// carry on with the next. [`HostError::NotStopped`] if the lane is not stopped.
    pub fn skip(&self, projection: &str, stream: &StreamId) -> Result<(), HostError> {
        self.resume(projection, stream, Resume::Skip)
    }

    /// What projection `name`'s sources reported: stops, open breakers and sustained outages.
    pub fn projection_status(&self, name: &str) -> Result<ProjectionStatus, HostError> {
        let mut inner = self.inner.borrow_mut();
        let object = inner.model.object_name(&Address::projection(name));
        inner.slot(&object)?.tx(|db, object| object.projection_status(db).map(Applied::new))
    }

    fn resume(&self, projection: &str, stream: &StreamId, resume: Resume) -> Result<(), HostError> {
        let mut inner = self.inner.borrow_mut();
        let address = Address::aggregate(stream.aggregate.as_str(), stream.id.as_str());
        let name = inner.model.object_name(&address);
        let (now, lane) = (inner.now, format!("sink:{projection}"));
        inner.slot(&name)?.tx(|db, object| object.resume_lane(db, &lane, resume, now))?;
        Ok(())
    }

    /// Run decisions as the explorer does: a delivered decision holds and is answered
    /// [`HostError::Pending`], and its primary's `decide` job finishes it in steps.
    pub(crate) fn set_stepwise(&self) {
        self.inner.borrow_mut().stepwise = true;
    }

    pub fn model(&self) -> Arc<Model> {
        self.inner.borrow().model.clone()
    }

    pub fn now(&self) -> Millis {
        self.inner.borrow().now
    }

    pub fn set_now(&self, now: Millis) {
        self.inner.borrow_mut().now = now;
    }

    pub fn advance(&self, millis: Millis) {
        let mut inner = self.inner.borrow_mut();
        inner.now = inner.now.saturating_add(millis);
    }

    /// Skew one object's wall clock by `millis` from everyone else's (negative: behind). It
    /// commits and applies by that clock; causal stamps ([`gesta_core::hlc`]) keep causes
    /// ahead of effects regardless.
    pub fn set_skew(&self, target: &Address, millis: i64) {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.skew.insert(name, millis);
    }

    pub fn set_faults(&self, faults: Faults) {
        let mut inner = self.inner.borrow_mut();
        inner.faults = faults;
        inner.rng = faults.seed;
    }

    /// Aim [`Faults`] at the lanes whose target object name starts with one of `prefixes`
    /// (`Bank.view:Payments/`, say); empty, the default, aims them at every lane. As
    /// `GESTA_FAULT_TARGETS` does on Cloudflare.
    pub fn set_fault_targets(&self, prefixes: impl IntoIterator<Item = impl Into<String>>) {
        self.inner.borrow_mut().fault_targets = prefixes.into_iter().map(Into::into).collect();
    }

    /// Limits for every object (existing ones are rebuilt; their storage is kept).
    pub fn set_limits(&self, limits: Limits) -> Result<(), HostError> {
        let mut inner = self.inner.borrow_mut();
        inner.limits = limits;
        inner.key_cache = KeyCache::new(limits.key_cache, KEY_CACHE_CAPACITY);
        let model = inner.model.clone();
        let vault = inner.vault.clone();
        for slot in inner.objects.values_mut() {
            slot.rebuild(&model, limits, &vault)?;
        }
        Ok(())
    }

    /// Deploy a new version of the model over the same storage. Objects it no longer hosts are
    /// orphaned, as a removed consumer's Durable Objects are on Cloudflare: kept, unreachable,
    /// and found as they were by a later build that hosts them again. An object the new build
    /// hosts keeps its sockets, as a deploy on Cloudflare keeps hibernated sockets: each keeps
    /// its attachment, cursor and deadline alike, and hears the new build's next pass. An
    /// orphan's sockets are dropped (`1006`). The new build loads only its declared vault roots
    /// and starts with an empty sealing cache. The holder index survives.
    pub fn upgrade(&self, model: Model) {
        let mut inner = self.inner.borrow_mut();
        let model = Arc::new(model);
        let limits = inner.limits;
        inner.reload_vault(&model);
        let vault = inner.vault.clone();
        let objects = std::mem::take(&mut inner.objects);
        let orphans = std::mem::take(&mut inner.orphans);
        for (name, mut slot) in objects.into_iter().chain(orphans) {
            slot.next = None;
            slot.following = follow::Following::default();
            match host(model.clone(), &name, limits, &vault) {
                Ok(object) => {
                    slot.object = object;
                    slot.model = model.clone();
                    inner.objects.insert(name, slot);
                }
                Err(_) => {
                    slot.drop_connections();
                    slot.object.unload_vault();
                    inner.orphans.insert(name, slot);
                }
            }
        }
        inner.model = model;
    }

    pub(crate) fn admit_command<'a>(
        &self,
        request: &'a CommandRequest,
    ) -> Result<Cow<'a, CommandRequest>, HostError> {
        let inner = self.inner.borrow();
        inner.token_keys.command(inner.model.name(), request)
    }

    /// Verify the command's dependency before fetching any keys, then commit it. A client
    /// supplies a receipt's token in [`SendMeta::after`], never raw marks or a stamp.
    pub fn send(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, HostError> {
        let request = self.admit_command(request)?;
        self.send_admitted(target, &request, None)
    }

    /// The keys of the named subjects `value` seals under, as a Worker fetches them before a
    /// command's transaction: from the key cache ([`gesta_host::Limits::key_cache`]), or
    /// from each subject's key object, which makes one if it has none. Refused as
    /// [`Object::plan`] refuses, and with 410 for a forgotten subject.
    pub fn fetch_keys(&self, target: &Address, value: &Json) -> Result<SealKeys, HostError> {
        self.inner.borrow_mut().fetch_keys(target, value)
    }

    /// Commit a command with the keys [`Memory::fetch_keys`] returned: the second half of
    /// [`Memory::send`], so the explorer can schedule steps between the two.
    pub fn send_with_keys(
        &self,
        target: &Address,
        request: &CommandRequest,
        keys: &SealKeys,
    ) -> Result<CommandResponse, HostError> {
        let request = self.admit_command(request)?;
        self.send_admitted(target, &request, Some(keys))
    }

    /// The explorer may already have fetched the named keys in a separate step.
    pub(crate) fn send_admitted(
        &self,
        target: &Address,
        request: &CommandRequest,
        keys: Option<&SealKeys>,
    ) -> Result<CommandResponse, HostError> {
        let mut inner = self.inner.borrow_mut();
        let fetched;
        let keys = match keys {
            Some(keys) => keys,
            None => {
                fetched = inner.fetch_keys(target, &request.payload)?;
                &fetched
            }
        };
        let name = inner.model.object_name(target);
        let now = inner.clock(&name);
        let response = inner.traced(&name, &Causes::new(), |inner| {
            inner.sealing_tx(&name, |db, object| object.handle_with_keys(db, request, keys, now))
        })?;
        inner.journal_response(&name, target, &request.command, &response, Origin::Client)?;
        inner.token_keys.sign_response(inner.model.name(), response)
    }

    /// Replace aggregate instance `target`'s history with a roll-up of its state
    /// ([`gesta_core::Compaction`]). The roll-up is stored when this returns; the events before
    /// it are handed to the keeper and removed as the instance's alarms come
    /// ([`Memory::settle`]).
    pub fn compact(&self, target: &Address) -> Result<Compacted, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let now = inner.clock(&name);
        inner.traced(&name, &Causes::new(), |inner| {
            inner.slot(&name)?.tx(|db, object| object.compact(db, now))
        })
    }

    /// View key `target`'s relays, and what its partitions last reported to it.
    pub fn hot_status(&self, target: &Address) -> Result<gesta_host::follow::HotStatus, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.slot(&name)?.tx(|db, object| object.hot_status(db).map(Applied::new))
    }

    /// How aggregate instance `target`'s compaction stands.
    pub fn compaction_status(&self, target: &Address) -> Result<CompactionStatus, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.slot(&name)?.tx(|db, object| object.compaction_status(db).map(Applied::new))
    }

    /// Rewrite an aggregate instance's stored history, or delete it ([`RewriteRequest`]), as a
    /// caller does. A rewrite that fits one page answers done; any other is accepted and runs
    /// as the instance's alarms come ([`Memory::settle`]), and a resend of its id answers how it
    /// ended.
    pub fn rewrite(
        &self,
        target: &Address,
        request: &RewriteRequest,
    ) -> Result<RewriteResponse, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let subjects = inner
            .slot(&name)?
            .tx(|db, object| object.rewrite_subjects(db, request).map(Applied::new))?;
        let keys = inner.fetch_named(&subjects, true)?;
        let now = inner.clock(&name);
        let response = inner.traced(&name, &Causes::new(), |inner| {
            inner.sealing_tx(&name, |db, object| object.rewrite(db, request, &keys, now))
        })?;
        inner.token_keys.sign_rewrite(inner.model.name(), response)
    }

    /// [`Memory::rewrite`], then, while the rewrite runs in the background, alarms, earliest
    /// first, sending the request again after each, until it ends: the platforms' wait, which
    /// in memory always runs to the end. It answers [`RewriteResponse::Accepted`] only when
    /// nothing is left to run (an archive that never answers, say).
    pub fn rewrite_waiting(
        &self,
        target: &Address,
        request: &RewriteRequest,
    ) -> Result<RewriteResponse, MemoryError> {
        let mut alarms = 0;
        loop {
            let answer = self.rewrite(target, request)?;
            if !matches!(answer, RewriteResponse::Accepted { .. }) {
                return Ok(answer);
            }
            let mut inner = self.inner.borrow_mut();
            let Some(next) = inner.next_due(None) else { return Ok(answer) };
            alarms += 1;
            if alarms >= MAX_ALARMS {
                return Err(MemoryError::NotSettling(alarms));
            }
            inner.run_alarm(&next)?;
        }
    }

    pub(crate) fn admit_record<'a>(
        &self,
        meta: &'a SendMeta,
    ) -> Result<Cow<'a, SendMeta>, HostError> {
        if meta.after.is_empty() {
            return Ok(Cow::Borrowed(meta));
        }
        let inner = self.inner.borrow();
        inner.token_keys.admit(inner.model.name(), meta).map(Cow::Owned)
    }

    /// Import trusted, already-decided events. They reach views and projections, never policies.
    /// An import may supply internal marks and a stamp or a signed token, but not both.
    pub fn record(
        &self,
        stream: &StreamId,
        events: &[Json],
        meta: &SendMeta,
    ) -> Result<CommandResponse, HostError> {
        let meta = self.admit_record(meta)?;
        self.record_as(stream, events, &[], &meta)
    }

    /// [`Memory::record`] for history written by older code: each event as stored, with its kind
    /// and revision. Stored as given; upcast whenever it is read.
    pub fn record_stored(
        &self,
        stream: &StreamId,
        events: &[(String, u32, Json)],
        meta: &SendMeta,
    ) -> Result<CommandResponse, HostError> {
        let meta = self.admit_record(meta)?;
        let payloads: Vec<Json> = events.iter().map(|(_, _, payload)| payload.clone()).collect();
        let stored_as: Vec<(String, u32)> =
            events.iter().map(|(kind, rev, _)| (kind.clone(), *rev)).collect();
        self.record_as(stream, &payloads, &stored_as, &meta)
    }

    fn record_as(
        &self,
        stream: &StreamId,
        events: &[Json],
        stored_as: &[(String, u32)],
        meta: &SendMeta,
    ) -> Result<CommandResponse, HostError> {
        let mut inner = self.inner.borrow_mut();
        let target = Address::aggregate(&stream.aggregate, &stream.id);
        let name = inner.model.object_name(&target);
        let now = inner.clock(&name);
        let keys = inner.fetch_keys(&target, &Json::Array(events.to_vec()))?;
        let response = inner.traced(&name, &Causes::new(), |inner| {
            inner.sealing_tx(&name, |db, object| {
                object.record_with_keys(db, events, stored_as, meta, &keys, now)
            })
        })?;
        inner.journal_response(&name, &target, "$record", &response, Origin::Seed)?;
        inner.token_keys.sign_response(inner.model.name(), response)
    }

    pub fn read(&self, target: &Address) -> Result<Snapshot, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.read(&name, None)
    }

    /// Read `target`, a split view's key once it has asked the partitions `token` names, running
    /// nothing.
    pub(crate) fn read_asking(
        &self,
        target: &Address,
        token: &Token,
    ) -> Result<Snapshot, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.read(&name, Some(token))
    }

    /// Evict `target`'s object, as the platform does to an idle one: its memory is lost, its
    /// storage, its alarm and its sockets stay. A relay forgets the state it held.
    pub fn evict(&self, target: &Address) -> Result<(), HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let alarm = inner.slot(&name)?.alarm;
        inner.restart(&name)?;
        inner.slot(&name)?.alarm = alarm;
        Ok(())
    }

    /// Read a view key after `token` (see [`Token`]): run alarms, earliest first, only until the
    /// key has applied what the token says it was sent. `caught_up` is false if nothing was left
    /// to run first (the deliveries were dead-lettered), or at once, running nothing, for an
    /// overflowed token ([`Token::overflowed`]).
    pub fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, MemoryError> {
        let token = self.verify_token(token)?;
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let caught_up = inner.catch_up(&name, &token)?;
        let snapshot = inner.read(&name, None)?;
        Ok(ReadAfter { snapshot, caught_up })
    }

    /// Whether `projection` has delivered what `token` lists for it
    /// ([`gesta_host::Domain::projected`]). Runs the objects' due work for up to 5 s of virtual
    /// time, as a platform's read waits: a store that stays down, or a lane that stays stopped,
    /// answers `caught_up: false`. A token naming more than [`gesta_host::MAX_PROJECTED_STREAMS`]
    /// of its streams is refused; an overflowed one answers at once, not caught up.
    pub fn projected(&self, projection: &str, token: &Token) -> Result<CaughtUp, MemoryError> {
        let token = self.verify_token(token)?;
        let mut inner = self.inner.borrow_mut();
        if !inner.model.projections().any(|name| name == projection) {
            return Err(HostError::UnknownObject(format!("projection {projection}")).into());
        }
        let streams = match token.projection_read(projection)? {
            ProjectionRead::Ask(streams) => streams,
            ProjectionRead::Overflowed => return Ok(CaughtUp::default()),
        };
        let deadline = inner.now.saturating_add(READ_WAIT);
        let mut alarms = 0;
        loop {
            let mut answers = Vec::new();
            for (source, seq) in streams.iter().cloned() {
                let name =
                    inner.model.object_name(&Address::aggregate(&source.aggregate, &source.id));
                let answer = inner
                    .slot(&name)?
                    .tx(|db, object| object.projected(db, projection, seq).map(Applied::new))?;
                answers.push((source, answer));
            }
            let answer = CaughtUp::of(answers);
            if answer.caught_up {
                return Ok(answer);
            }
            let Some(next) = inner.next_due(Some(deadline)) else { return Ok(answer) };
            alarms += 1;
            if alarms >= MAX_ALARMS {
                return Err(MemoryError::NotSettling(alarms));
            }
            inner.run_alarm(&next)?;
        }
    }

    /// Every event of a stream as stored, archived ones included.
    pub fn events(&self, stream: &StreamId) -> Result<Vec<StoredEvent>, HostError> {
        let target = Address::aggregate(&stream.aggregate, &stream.id);
        Ok(self.history(&target)?.into_iter().map(|entry| entry.event).collect())
    }

    /// An object's whole history as stored (an aggregate's events, a view's inbox): archived
    /// segments, read back and verified, then the local rows.
    pub fn history(&self, target: &Address) -> Result<Vec<HistoryEntry>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.history(&name)
    }

    /// The segments an object has sealed into the archive.
    pub fn segments(&self, target: &Address) -> Result<Vec<SegmentRef>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.slot(&name)?.tx(|db, object| object.segments(db).map(Applied::new))
    }

    /// Keys in the archive.
    pub fn archive_keys(&self) -> Vec<String> {
        self.inner.borrow().archive.keys()
    }

    /// How many writes stored a segment (retries of one segment included).
    pub fn archive_writes(&self) -> u64 {
        self.inner.borrow().archive.writes()
    }

    /// Remove a segment from the archive, as if it were lost. Returns whether it was there.
    pub fn archive_remove(&self, key: &str) -> bool {
        self.inner.borrow().archive.remove(key)
    }

    /// The bytes the archive holds at `key`, if any: for tests of what an object wrote there.
    pub fn archive_get(&self, key: &str) -> Option<Vec<u8>> {
        self.inner.borrow().archive.bytes(key)
    }

    /// Put `bytes` in the archive at `key`, as another writer would: for tests of what an object
    /// deletes from the archive and what it leaves alone.
    pub fn archive_put(&self, key: &str, bytes: Vec<u8>) {
        self.inner.borrow().archive.insert(key, bytes);
    }

    pub fn set_archive_faults(&self, faults: ArchiveFaults) {
        self.inner.borrow().archive.set_faults(faults);
    }

    /// Crash the isolate at background step `step` (counted from this memory's start, as
    /// [`Memory::steps`] counts). Each archive or refold transaction and archive call is a
    /// step. So are a key registration, its first insert, and each vault rotation transaction.
    /// A projection drain's completion, a lane report and each step of a rewrite run's close
    /// also count, including the call that starts closing.
    /// A crash loses the answer but keeps committed storage. Alarms retry; clients can resend.
    pub fn crash_at(&self, step: usize, crash: Crash) {
        self.inner.borrow_mut().crash = Some((step, crash));
    }

    /// Background steps run so far ([`Memory::crash_at`]).
    pub fn steps(&self) -> usize {
        self.inner.borrow().steps
    }

    /// Run one alarm of `target` now, due or not, as when a platform fires it.
    pub fn alarm(&self, target: &Address) -> Result<(), MemoryError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.run_alarm(&name)?;
        Ok(())
    }

    /// Run due alarms (advancing the virtual clock to backed-off ones) until nothing is pending.
    pub fn settle(&self) -> Result<Settled, MemoryError> {
        let mut inner = self.inner.borrow_mut();
        let mut settled = Settled::default();
        while let Some(name) = inner.next_due(None) {
            if settled.alarms >= MAX_ALARMS {
                return Err(MemoryError::NotSettling(settled.alarms));
            }
            settled.alarms += 1;
            settled.delivered += inner.run_alarm(&name)?;
        }
        Ok(settled)
    }

    /// Like [`Memory::settle`], but virtual time stops `millis` from now: for runs where some
    /// deliveries keep being put off (a full target) and would never settle. Ends with the clock
    /// at that deadline.
    pub fn settle_for(&self, millis: Millis) -> Result<Settled, MemoryError> {
        let mut inner = self.inner.borrow_mut();
        let deadline = inner.now.saturating_add(millis);
        let mut settled = Settled::default();
        while let Some(name) = inner.next_due(Some(deadline)) {
            if settled.alarms >= MAX_ALARMS {
                return Err(MemoryError::NotSettling(settled.alarms));
            }
            settled.alarms += 1;
            settled.delivered += inner.run_alarm(&name)?;
        }
        inner.now = inner.now.max(deadline);
        Ok(settled)
    }

    /// Forget a named subject: its key object deletes the key and keeps a tombstone, for good.
    /// Idempotent. Every box sealed under it stays where it is and no longer opens.
    pub fn forget(&self, subject: &str) -> Result<(), HostError> {
        gesta_core::sealed::check_subject(subject)?;
        let mut inner = self.inner.borrow_mut();
        if inner.model.vault().is_none() {
            return Err(HostError::NoVault);
        }
        let name = inner.model.object_name(&Address::key(subject));
        let now = inner.clock(&name);
        inner.key_call(&name, |db, object| object.key_forget(db, now))
    }

    /// Whether named subject `subject` was forgotten: its key object holds a tombstone. Reads
    /// without creating the key object.
    pub fn forgotten(&self, subject: &str) -> Result<bool, MemoryError> {
        let inner = self.inner.borrow();
        let name = inner.model.object_name(&Address::key(subject));
        let Some(slot) = inner.objects.get(&name) else {
            return Ok(false);
        };
        let keys = "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'gesta_keys'";
        if slot.db.query(keys, &[]).map_err(HostError::from)?.is_empty() {
            return Ok(false);
        }
        let to = SqlValue::Text(format!("s:{subject}"));
        let rows = slot
            .db
            .query("SELECT forgotten_at FROM gesta_keys WHERE subject = ?1", &[to])
            .map_err(HostError::from)?;
        Ok(rows.first().and_then(|row| row.first()).is_some_and(|at| *at != SqlValue::Null))
    }

    /// What each sealed value in `sealed` holds ([`gesta_host::Domain::reveal`]): each
    /// subject's holder opens its boxes, asked once, never through the sealing cache. A holder
    /// that fails answers [`RevealError::Unavailable`] for its values.
    pub fn reveal(&self, sealed: &[Json]) -> Result<Vec<Answer>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let plan = gesta_host::reveal::plan(&inner.model, sealed);
        let mut answers = Vec::with_capacity(plan.holders().len());
        for holder in plan.holders() {
            let name = inner.model.object_name(&holder.address);
            let opened = inner
                .slot(&name)
                .and_then(|slot| slot.tx(|db, o| o.reveal(db, &holder.boxes).map(Applied::new)));
            answers.push(opened.map_err(|error| RevealError::Unavailable(error.to_string())));
        }
        Ok(plan.finish(answers))
    }

    /// An object's state with each sealed value replaced by what it holds, or by its forgotten
    /// form: what `GET /view/{view}/{key}?reveal=1` answers. A value that does not reveal (500
    /// here, 502 from a Worker) fails the read.
    pub fn read_revealed(&self, target: &Address) -> Result<Snapshot, HostError> {
        let mut snapshot = self.read(target)?;
        let sealed = gesta_host::reveal::sentinels(&snapshot.state);
        if sealed.is_empty() {
            return Ok(snapshot);
        }
        let answers = self.reveal(&sealed)?;
        gesta_host::reveal::substitute(&mut snapshot.state, answers)
            .map_err(|failure| HostError::Corrupt(failure.to_string()))?;
        Ok(snapshot)
    }

    /// Run `sql` against an object's own database, for tests that look at what it stores.
    pub fn object_query(
        &self,
        target: &Address,
        sql: &str,
    ) -> Result<Vec<gesta_host::Row>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let slot = inner.slot(&name)?;
        Ok(slot.db.query(sql, &[])?)
    }

    /// Create the group that holds `table` at an object, as its first write to the table would:
    /// for tests that seed the table with [`Memory::object_query`].
    pub fn ensure_table(&self, target: &Address, table: &str) -> Result<(), HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let slot = inner.slot(&name)?;
        slot.object.ensure_table(&slot.db, table)
    }

    /// Each object's tables, by the object's name: for tests of what each kind creates.
    pub fn tables(&self) -> Result<BTreeMap<String, BTreeSet<String>>, HostError> {
        let inner = self.inner.borrow();
        let mut tables = BTreeMap::new();
        for (name, slot) in &inner.objects {
            let rows = slot
                .db
                .query("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name", &[])?;
            let names = rows.iter().filter_map(|row| row.first()?.as_str()).map(str::to_string);
            tables.insert(name.clone(), names.collect());
        }
        Ok(tables)
    }

    /// Every place Memory stores `needle` as text, for plaintext scans: each object's tables
    /// (`"{object} {table}"`), archive segments (`"archive {key}"`), D1 databases
    /// (`"d1 {database}"`) and queue messages (`"queue {name}"`). Values held as text inside
    /// JSON count as they are stored, escaped.
    pub fn find(&self, needle: &str) -> Result<Vec<String>, MemoryError> {
        let mut inner = self.inner.borrow_mut();
        let mut found = Vec::new();
        let dbs = inner.objects.iter().chain(inner.orphans.iter());
        for (name, slot) in dbs {
            let tables = slot
                .db
                .query("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name", &[])
                .map_err(HostError::from)?;
            for table in tables.iter().filter_map(|row| row.first()?.as_str()) {
                let rows = slot
                    .db
                    .query(&format!("SELECT * FROM \"{table}\""), &[])
                    .map_err(HostError::from)?;
                let holds = |value: &SqlValue| match value {
                    SqlValue::Text(text) => text.contains(needle),
                    SqlValue::Blob(bytes) => {
                        bytes.windows(needle.len().max(1)).any(|w| w == needle.as_bytes())
                    }
                    _ => false,
                };
                if rows.iter().flatten().any(holds) {
                    found.push(format!("{name} {table}"));
                }
            }
        }
        found.extend(
            inner.archive.find(needle.as_bytes()).into_iter().map(|key| format!("archive {key}")),
        );
        for (name, db) in &mut inner.databases {
            let dump = db
                .dump()
                .map_err(|error| MemoryError::Database { database: name.clone(), error })?;
            if dump.to_string().contains(needle) {
                found.push(format!("d1 {name}"));
            }
        }
        #[cfg(feature = "postgres")]
        for (name, store) in &inner.postgres {
            let dump = store
                .db
                .dump()
                .map_err(|error| MemoryError::Database { database: name.clone(), error })?;
            if dump.to_string().contains(needle) {
                found.push(format!("postgres {name}"));
            }
        }
        for (name, messages) in &inner.queues {
            let text =
                serde_json::to_string(messages).map_err(|e| HostError::Corrupt(e.to_string()))?;
            if text.contains(needle) {
                found.push(format!("queue {name}"));
            }
        }
        Ok(found)
    }

    /// Bytes of storage the object at `target` uses ([`gesta_host::SqlConn::database_size`]).
    pub fn storage(&self, target: &Address) -> Result<u64, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let slot = inner.slot(&name)?;
        Ok(gesta_host::SqlConn::database_size(&slot.db)?)
    }

    /// Messages still queued in any outbox.
    pub fn pending(&self) -> Result<u64, HostError> {
        let mut inner = self.inner.borrow_mut();
        let mut total = 0;
        for slot in inner.objects.values_mut() {
            total += slot.tx(|db, object| object.pending(db).map(Applied::new))?;
        }
        Ok(total)
    }

    /// Apply `migrations` to the stand-in for D1 database `name` (those not applied yet, recorded
    /// in `d1_migrations` as wrangler does). Returns the names applied.
    pub fn migrate(
        &self,
        name: &str,
        migrations: &[Migration],
    ) -> Result<Vec<&'static str>, MemoryError> {
        let mut inner = self.inner.borrow_mut();
        let db = inner.database(name)?;
        db.migrate(migrations)
            .map_err(|error| MemoryError::Database { database: name.into(), error })
    }

    /// Take database `name` down: every batch a lane sends it fails as unreachable, until
    /// [`Memory::bring_up`]. [`Memory::query`] still reaches it.
    pub fn take_down(&self, name: &str) {
        self.set_down(name, true);
    }

    fn set_down(&self, name: &str, down: bool) {
        let mut inner = self.inner.borrow_mut();
        if inner.is_postgres(name) {
            #[cfg(feature = "postgres")]
            if let Ok(db) = inner.postgres(name) {
                db.down.set(down);
            }
        } else if let Ok(db) = inner.database(name) {
            db.down.set(down);
        }
    }

    /// Bring database `name` back after [`Memory::take_down`].
    pub fn bring_up(&self, name: &str) {
        self.set_down(name, false);
    }

    /// How many batches lanes sent database `name`, answered or not.
    pub fn database_calls(&self, name: &str) -> u64 {
        let mut inner = self.inner.borrow_mut();
        if inner.is_postgres(name) {
            #[cfg(feature = "postgres")]
            return inner.postgres(name).map_or(0, |db| db.calls.get());
            #[cfg(not(feature = "postgres"))]
            return 0;
        }
        inner.database(name).map_or(0, |db| db.calls.get())
    }

    /// Query database `name`, rows as JSON objects: the stand-in for a D1 database (`?N`
    /// parameters), or with the `postgres` feature a Postgres binding's database (`$N`; a read,
    /// each row as `to_jsonb` makes it).
    pub fn query(
        &self,
        name: &str,
        sql: &str,
        params: impl IntoIterator<Item = SqlArg>,
    ) -> Result<Vec<Json>, MemoryError> {
        let mut inner = self.inner.borrow_mut();
        if inner.is_postgres(name) {
            let failed = |error| MemoryError::Database { database: name.into(), error };
            #[cfg(feature = "postgres")]
            {
                let params: Vec<SqlArg> = params.into_iter().collect();
                return inner.postgres(name)?.query(sql, &params).map_err(failed);
            }
            #[cfg(not(feature = "postgres"))]
            {
                let _ = (sql, params.into_iter().count());
                return Err(failed("Postgres needs gesta-memory's `postgres` feature".into()));
            }
        }
        let db = inner.database(name)?;
        let mut results = db
            .transaction(&[Statement::new(sql, params)])
            .map_err(|error| MemoryError::Database { database: name.into(), error })?;
        Ok(results.pop().unwrap_or_default())
    }

    /// Every message queue `name` received so far, duplicates included (queues deliver at least
    /// once: a lost acknowledgement makes the sender send again).
    pub fn queue(&self, name: &str) -> Vec<Queued> {
        self.inner.borrow().queues.get(name).cloned().unwrap_or_default()
    }

    pub fn journal(&self) -> Vec<JournalEntry> {
        self.inner.borrow().journal.clone()
    }

    /// Everything observable, in a form that reads the same whatever order it was reached in:
    /// each written object's state and version (an aggregate's events too, without their
    /// times), dead letters per object, every D1 table's rows, the ids each queue received, and
    /// the archive's keys. Two runs that converged have equal fingerprints.
    pub fn fingerprint(&self) -> Result<Json, MemoryError> {
        let mut inner = self.inner.borrow_mut();
        let names: Vec<String> = inner.objects.keys().cloned().collect();
        let mut objects = serde_json::Map::new();
        let mut dead = serde_json::Map::new();
        for name in names {
            let slot = inner.slot(&name)?;
            let snapshot = slot.tx(|db, object| object.read(db).map(Applied::new))?;
            let letters = slot.tx(|db, object| object.dead_letters(db).map(Applied::new))?;
            if !letters.is_empty() {
                dead.insert(name.clone(), Json::from(letters.len()));
            }
            if snapshot.version == 0 {
                continue;
            }
            let mut entry = serde_json::Map::new();
            entry.insert("state".into(), snapshot.state);
            entry.insert("version".into(), Json::from(snapshot.version));
            if slot.object.address().kind == ObjectKind::Aggregate {
                let events: Vec<Json> = inner
                    .history(&name)?
                    .into_iter()
                    .map(|entry| {
                        let event = entry.event;
                        serde_json::json!([
                            event.seq,
                            event.kind,
                            event.rev,
                            event.payload,
                            event.meta.command_id
                        ])
                    })
                    .collect();
                entry.insert("events".into(), Json::Array(events));
            }
            objects.insert(name, Json::Object(entry));
        }
        let mut databases = serde_json::Map::new();
        for (name, db) in &inner.databases {
            let dump = db
                .dump()
                .map_err(|error| MemoryError::Database { database: name.clone(), error })?;
            databases.insert(name.clone(), dump);
        }
        #[cfg(feature = "postgres")]
        for (name, store) in &inner.postgres {
            let dump = store
                .db
                .dump()
                .map_err(|error| MemoryError::Database { database: name.clone(), error })?;
            databases.insert(name.clone(), dump);
        }
        let queues: serde_json::Map<String, Json> = inner
            .queues
            .iter()
            .map(|(name, messages)| {
                let ids: std::collections::BTreeSet<&str> =
                    messages.iter().map(|message| message.id.as_str()).collect();
                (name.clone(), serde_json::json!(ids))
            })
            .collect();
        Ok(serde_json::json!({
            "objects": objects,
            "dead": dead,
            "databases": databases,
            "queues": queues,
            "archive": inner.archive.keys(),
        }))
    }

    /// Deliver `message` to `target` as a lane would, outside any outbox: for tests of what a
    /// receiver does with an order no schedule would choose (a view key handed an effect before
    /// its cause).
    pub fn deliver(&self, target: &Address, message: &Message) -> Result<Note, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let now = inner.clock(&name);
        let input = match message {
            Message::Event { source, event, .. } => {
                inner.oracle.through(&(source.to_string(), event.seq))
            }
            _ => Causes::new(),
        };
        let note = inner.traced(&name, &input, |inner| {
            inner.slot(&name)?.tx(|db, object| object.receive(db, message, now))
        })?;
        inner.tell(&name)?;
        Ok(note)
    }

    /// Deliver `messages` to view key `target` in one transaction, as a lane does
    /// ([`Object::receive_batch`]), outside any outbox. If it fails, nothing was applied.
    pub fn deliver_all(
        &self,
        target: &Address,
        messages: &[Message],
    ) -> Result<Vec<Note>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let now = inner.clock(&name);
        let notes = inner.traced(&name, &Causes::new(), |inner| {
            inner.slot(&name)?.tx(|db, object| object.receive_batch(db, messages, now))
        })?;
        inner.tell(&name)?;
        Ok(notes)
    }

    /// What `target` dead-lettered: deliveries it gave up on, and (a view key) events whose
    /// cause was dead-lettered on its way.
    pub fn dead_letters(&self, target: &Address) -> Result<Vec<DeadLetter>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.slot(&name)?.tx(|db, object| object.dead_letters(db).map(Applied::new))
    }

    /// The causes of event `seq` of `stream`, as the transactions ran: what its commit followed
    /// along chains of commands, reactions, timers and saga steps. Recorded from what memory
    /// ran, never from marks.
    pub fn causes(&self, stream: &StreamId, seq: u64) -> Vec<(StreamId, u64)> {
        let inner = self.inner.borrow();
        inner
            .oracle
            .causes(&(stream.to_string(), seq))
            .into_iter()
            .filter_map(|(stream, seq)| StreamId::parse(&stream).map(|stream| (stream, seq)))
            .collect()
    }

    /// What breaks exactly-once, per-source order or causal order in any view key's inbox: an
    /// event applied twice, before an earlier event of its source, or (ordered views) before
    /// one of its causes ([`Memory::causes`]). And, once settled, what is still parked.
    /// Empty when every inbox is in order.
    pub fn inbox_violations(&self) -> Result<Vec<String>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let names: Vec<String> = inner.objects.keys().cloned().collect();
        let mut violations = Vec::new();
        for name in names {
            let address = inner.slot(&name)?.object.address().clone();
            if !address.kind.folds_view() {
                continue;
            }
            let ordered = inner.model.ordered(&format!("view:{}", address.name));
            let entries = inner.history(&name)?;
            let mut last: BTreeMap<String, u64> = BTreeMap::new();
            let mut at: BTreeMap<(String, u64), usize> = BTreeMap::new();
            for (index, entry) in entries.iter().enumerate() {
                let source = entry.source.to_string();
                let seq = entry.event.seq;
                if let Some(&before) = last.get(&source)
                    && seq <= before
                {
                    violations.push(format!(
                        "{name} applied {source} #{seq} at position {} after #{before}",
                        entry.position
                    ));
                }
                last.insert(source.clone(), seq);
                at.entry((source, seq)).or_insert(index);
            }
            if ordered {
                for (index, entry) in entries.iter().enumerate() {
                    let event = (entry.source.to_string(), entry.event.seq);
                    for cause in inner.oracle.causes(&event) {
                        if at.get(&cause).is_some_and(|&later| later > index) {
                            violations.push(format!(
                                "{name} applied {}:{} at position {} before its cause {}:{}",
                                event.0, event.1, entry.position, cause.0, cause.1
                            ));
                        }
                    }
                }
            }
            let parked = ints(&inner.slot(&name)?.db, "SELECT COUNT(*) FROM gesta_parked", &[]);
            if let Some(&count) = parked.first().filter(|&&count| count > 0) {
                violations.push(format!("{name} still has {count} parked events"));
            }
        }
        Ok(violations)
    }

    /// Steps enabled now, each with the time it fell due ([`crate::Explorer`]).
    pub(crate) fn enabled(&self) -> Result<Vec<(Step, Millis)>, HostError> {
        self.inner.borrow_mut().enabled()
    }

    /// Take one step ([`crate::Explorer`]).
    pub(crate) fn take(&self, step: &Step, fault: Option<Fault>) -> Result<(), HostError> {
        self.inner.borrow_mut().run_step(step, fault)
    }

    /// Whether every object runs the build last rolled out ([`crate::World::rolled_out`]).
    pub(crate) fn rolled_out(&self) -> bool {
        let inner = self.inner.borrow();
        inner.objects.values().all(|slot| Arc::ptr_eq(&slot.model, &inner.model))
    }

    /// Move the clock to the next step that is waiting (a backoff). False if none is.
    pub(crate) fn wait(&self) -> Result<bool, HostError> {
        let mut inner = self.inner.borrow_mut();
        match inner.next_at()? {
            Some(at) => {
                inner.now = inner.now.max(at);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Start rolling out `model`: objects created from now on run it, and each existing one
    /// moves to it at its own `Upgrade` step ([`crate::Explorer`]). An orphan it hosts again is
    /// back at once, its alarm with it: on Cloudflare an alarm fires whatever the build.
    pub(crate) fn begin_rollout(&self, model: Arc<Model>) {
        let mut inner = self.inner.borrow_mut();
        inner.reload_vault(&model);
        let (limits, vault) = (inner.limits, inner.vault.clone());
        for (name, slot) in std::mem::take(&mut inner.orphans) {
            match host(model.clone(), &name, limits, &vault) {
                Ok(object) => {
                    let slot = Slot { object, model: model.clone(), ..slot };
                    inner.objects.insert(name, slot);
                }
                Err(_) => drop(inner.orphans.insert(name, slot)),
            }
        }
        inner.model = model;
    }

    /// Whether `target` has applied what `token` says it was sent, without running anything.
    pub(crate) fn caught_up(&self, target: &Address, token: &Token) -> Result<bool, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.has_caught_up(&name, token)
    }

    /// Read every object, as clients eventually do: one whose new build must refold first
    /// schedules the refold. True if any did.
    pub(crate) fn touch_all(&self) -> Result<bool, HostError> {
        let mut inner = self.inner.borrow_mut();
        let names: Vec<String> = inner.objects.keys().cloned().collect();
        let mut refolding = false;
        for name in names {
            match inner.slot(&name)?.tx(|db, object| object.read(db).map(Applied::new)) {
                Ok(_) => {}
                Err(HostError::Refolding { .. }) => refolding = true,
                Err(error) => return Err(error),
            }
        }
        Ok(refolding)
    }

    /// Start the backfill run of `target` (`view:Name` or `projection:Name`) if there is none,
    /// or another pass over a complete one, as the admin route does. Refused with
    /// [`HostError::PlanChanged`] if the run has another plan.
    pub fn backfill(&self, target: &str) -> Result<RunStatus, HostError> {
        let mut inner = self.inner.borrow_mut();
        let model = inner.model.clone();
        let unknown = || HostError::UnknownObject(target.to_string());
        let plan = model.plan(target).ok_or_else(unknown)?;
        let run = Address::run(target).ok_or_else(unknown)?;
        let (name, now) = (model.object_name(&run), inner.now);
        inner.slot(&name)?.tx(|db, object| object.begin(db, &plan, &Joiner::Admin, now))
    }

    /// Start rewrite run `run` of rewrite `rewrite` with `input`, as the admin route does
    /// ([`Model::rewrite_plan`]): one pass down the aggregate type's directory, each listed
    /// instance rewriting its history under the run's reserved id. Refused with 404 for a
    /// rewrite the model lacks (a delete is never a run), 400 for a bad name or input, 409 for
    /// other input under the same run. Begun again with its input, it changes nothing.
    pub fn rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<RunStatus, HostError> {
        let mut inner = self.inner.borrow_mut();
        let model = inner.model.clone();
        let target = gesta_core::rewrite_target(rewrite, run);
        let plan = model
            .rewrite_plan(rewrite, run, input)?
            .ok_or_else(|| HostError::UnknownObject(target.clone()))?;
        let address = Address::run(&target).ok_or(HostError::UnknownObject(target))?;
        let (name, now) = (model.object_name(&address), inner.now);
        inner.slot(&name)?.tx(|db, object| object.begin(db, &plan, &Joiner::Admin, now))
    }

    /// Close a completed rewrite run. Each directory node drops its input and stops sending
    /// late pokes. A retry returns the current status without restarting the walk.
    pub fn close_rewrite_run(&self, rewrite: &str, run: &str) -> Result<RunStatus, HostError> {
        gesta_core::check_name(rewrite).map_err(|_| HostError::InvalidRewriteName)?;
        gesta_core::check_run(run)?;
        let mut inner = self.inner.borrow_mut();
        let target = gesta_core::rewrite_target(rewrite, run);
        if inner.model.rewrite(rewrite).is_none() {
            return Err(HostError::UnknownObject(target));
        }
        let address = Address::run(&target).ok_or(HostError::UnknownObject(target))?;
        let name = inner.model.object_name(&address);
        let now = inner.now;
        inner
            .step(&name, |inner| {
                inner.slot(&name)?.tx(|db, object| object.close_rewrite_run(db, now))
            })?
            .ok_or_else(|| HostError::Unreachable {
                object: name,
                error: "crash during rewrite close".into(),
            })
    }

    /// Where rewrite run `run` of rewrite `rewrite` stands.
    pub fn rewrite_run_status(&self, rewrite: &str, run: &str) -> Result<RunStatus, HostError> {
        let target = gesta_core::rewrite_target(rewrite, run);
        if self.inner.borrow().model.rewrite(rewrite).is_none() {
            return Err(HostError::UnknownObject(target));
        }
        gesta_core::check_run(run)?;
        self.backfill_status(&target)
    }

    /// Where the backfill run of `target` stands.
    pub fn backfill_status(&self, target: &str) -> Result<RunStatus, HostError> {
        let mut inner = self.inner.borrow_mut();
        let run = Address::run(target).ok_or_else(|| HostError::UnknownObject(target.into()))?;
        let name = inner.model.object_name(&run);
        inner.slot(&name)?.tx(|db, object| object.run_status(db).map(Applied::new))
    }

    /// Wake an object without a request ([`Object::touch`]): false if it does not exist.
    pub fn touch(&self, target: &Address) -> Result<bool, HostError> {
        let mut inner = self.inner.borrow_mut();
        let (name, now) = (inner.model.object_name(target), inner.now);
        inner.slot(&name)?.tx(|db, object| object.touch(db, now))
    }

    /// The messages one object has waiting in its outbox, by lane ([`Object::lanes`]).
    pub fn lanes(&self, target: &Address) -> Result<Vec<(String, u64)>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.slot(&name)?.tx(|db, object| object.lanes(db).map(Applied::new))
    }

    /// The most events the view key at `target` held in its merge buffer
    /// ([`Object::merge_buffer`]) at the end of any transaction so far: what a backfill's merge
    /// costs it in storage. 0 for an object never loaded.
    pub fn merge_peak(&self, target: &Address) -> u64 {
        let inner = self.inner.borrow();
        let name = inner.model.object_name(target);
        inner.objects.get(&name).map_or(0, |slot| slot.merge_peak)
    }

    /// An aggregate instance's catch-up cursors, by route ([`Cursor`]).
    pub fn cursors(&self, target: &Address) -> Result<BTreeMap<String, Cursor>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.slot(&name)?.tx(|db, object| object.cursors(db).map(Applied::new))
    }

    /// Dead letters across every object.
    pub(crate) fn dead_letter_count(&self) -> Result<usize, HostError> {
        let mut inner = self.inner.borrow_mut();
        let mut count = 0;
        for slot in inner.objects.values_mut() {
            count += slot.tx(|db, object| object.dead_letters(db).map(Applied::new))?.len();
        }
        Ok(count)
    }

    pub fn journal_len(&self) -> usize {
        self.inner.borrow().journal.len()
    }

    /// Journal entries from position `start` on.
    pub fn journal_since(&self, start: usize) -> Vec<JournalEntry> {
        self.inner.borrow().journal.get(start..).map(<[_]>::to_vec).unwrap_or_default()
    }
}
