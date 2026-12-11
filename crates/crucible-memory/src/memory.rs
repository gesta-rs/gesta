use std::{
    any::Any,
    cell::RefCell,
    collections::{BTreeMap, btree_map},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};

use crucible_core::{
    Address, BindingKind, Json, Message, Migration, Millis, Model, Queued, SendMeta, SqlArg,
    Statement, StoredEvent, StreamId, Target,
};
use crucible_host::{
    Applied, CommandRequest, CommandResponse, DeadLetter, HostError, ItemOutcome, Lane, LaneReport,
    Limits, Note, Object, ReadAfter, Receipt, Snapshot, Token, projections,
};

use crate::{EPOCH, SqliteConn, d1::FakeD1};

/// Upper bound on alarms per `settle`, to turn a policy loop into an error instead of a hang.
const MAX_ALARMS: usize = 100_000;

/// Seeded fault injection for deliveries.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Faults {
    /// Probability that a delivery fails before the receiver sees it.
    pub fail_delivery: f64,
    /// Probability that the receiver commits but the sender never hears back (so it redelivers).
    pub lose_ack: f64,
    pub seed: u64,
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
    /// A policy's message reached its queue (again, if an acknowledgement was lost).
    Enqueued {
        queue: String,
        message: Queued,
        from: String,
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

/// What a `settle` did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Settled {
    pub alarms: usize,
    pub delivered: usize,
}

struct Slot {
    db: SqliteConn,
    object: Object,
    alarm: Option<Millis>,
}

fn panic_message(panic: &(dyn Any + Send)) -> String {
    if let Some(text) = panic.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = panic.downcast_ref::<String>() {
        text.clone()
    } else {
        "non-string panic".to_string()
    }
}

impl Slot {
    /// One transaction: commit on `Ok`, roll back on `Err` or panic (as Durable Objects do).
    fn tx<T>(
        &mut self,
        f: impl FnOnce(&SqliteConn, &Object) -> Result<Applied<T>, HostError>,
    ) -> Result<T, HostError> {
        self.db.begin()?;
        let result = catch_unwind(AssertUnwindSafe(|| f(&self.db, &self.object)))
            .unwrap_or_else(|panic| Err(HostError::Panicked(panic_message(panic.as_ref()))));
        let committed = result.and_then(|applied| {
            self.db.commit()?;
            Ok(applied)
        });
        match committed {
            Ok(applied) => {
                if let Some(at) = applied.alarm {
                    self.alarm = Some(at);
                }
                Ok(applied.value)
            }
            Err(error) => {
                let _ = self.db.rollback();
                self.object.invalidate();
                Err(error)
            }
        }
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

struct Inner {
    model: Arc<Model>,
    objects: BTreeMap<String, Slot>,
    now: Millis,
    limits: Limits,
    faults: Faults,
    rng: u64,
    journal: Vec<JournalEntry>,
    /// Every message each queue received, duplicates included.
    queues: BTreeMap<String, Vec<Queued>>,
    /// Stand-ins for D1 databases, by binding name, created on first use.
    databases: BTreeMap<String, FakeD1>,
}

impl Inner {
    fn slot(&mut self, name: &str) -> Result<&mut Slot, HostError> {
        Ok(match self.objects.entry(name.to_string()) {
            btree_map::Entry::Occupied(entry) => entry.into_mut(),
            btree_map::Entry::Vacant(entry) => {
                let object = Object::from_name(self.model.clone(), name)?.with_limits(self.limits);
                entry.insert(Slot { db: SqliteConn::open_in_memory()?, object, alarm: None })
            }
        })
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

    /// The object whose alarm runs next. Virtual time jumps straight to a delivery that is
    /// backing off, but not to housekeeping (receipt pruning, due weeks later): that runs only
    /// once the clock has been moved past it ([`Memory::advance`]).
    fn next_due(&mut self) -> Option<String> {
        let mut alarms: Vec<(Millis, String)> = self
            .objects
            .iter()
            .filter_map(|(name, slot)| slot.alarm.map(|at| (at, name.clone())))
            .collect();
        alarms.sort();
        for (at, name) in alarms {
            if at <= self.now {
                return Some(name);
            }
            let pending = self
                .slot(&name)
                .and_then(|slot| slot.tx(|db, object| object.pending(db).map(Applied::new)))
                .unwrap_or(0);
            if pending > 0 {
                self.now = at;
                return Some(name);
            }
        }
        None
    }

    fn run_alarm(&mut self, name: &str) -> Result<usize, HostError> {
        let now = self.now;
        let slot = self.slot(name)?;
        slot.alarm = None;
        let plan = slot.tx(|db, object| object.plan_drain(db, now))?;
        let reports: Vec<LaneReport> =
            plan.lanes.iter().map(|lane| self.deliver_lane(name, lane)).collect();
        let summary = self.slot(name)?.tx(|db, object| object.complete_drain(db, &reports, now))?;
        for dead in summary.dead {
            self.journal.push(JournalEntry::DeadLettered { from: name.to_string(), dead });
        }
        Ok(summary.delivered)
    }

    /// The in-memory transport: deliver a lane's messages in order, one transaction each.
    fn deliver_lane(&mut self, from: &str, lane: &Lane) -> LaneReport {
        match self.model.parse_target(&lane.target) {
            Some(Target::Object(_)) => self.deliver_to_object(from, lane),
            Some(Target::Binding { kind: BindingKind::Queue, name }) => {
                self.deliver_to_queue(from, &name, lane)
            }
            Some(Target::Binding { kind: BindingKind::D1, name }) => {
                self.deliver_to_d1(&name, lane)
            }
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
    fn deliver_to_d1(&mut self, name: &str, lane: &Lane) -> LaneReport {
        if self.roll(self.faults.fail_delivery) {
            return LaneReport::failed(lane, "injected fault: delivery failed", true);
        }
        let report = match self.database(name) {
            Ok(db) => projections::ready(projections::apply_lane(db, lane)).unwrap_or_else(|| {
                LaneReport::failed(lane, "the in-memory database cannot wait", false)
            }),
            Err(error) => LaneReport::failed(lane, error.to_string(), true),
        };
        if report.failure.is_none() && self.roll(self.faults.lose_ack) {
            return LaneReport::failed(lane, "injected fault: acknowledgement lost", true);
        }
        report
    }

    /// Queues accept a batch whole: like `sendBatch`, all of it or (a fault) none of it.
    fn deliver_to_queue(&mut self, from: &str, queue: &str, lane: &Lane) -> LaneReport {
        if self.roll(self.faults.fail_delivery) {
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
        if self.roll(self.faults.lose_ack) {
            return LaneReport::failed(lane, "injected fault: acknowledgement lost", true);
        }
        LaneReport::from_outcomes(lane, &outcomes)
    }

    fn deliver_to_object(&mut self, from: &str, lane: &Lane) -> LaneReport {
        let now = self.now;
        let mut outcomes = Vec::with_capacity(lane.items.len());
        for item in &lane.items {
            if self.roll(self.faults.fail_delivery) {
                outcomes.push(ItemOutcome::Failed {
                    error: "injected fault: delivery failed".into(),
                    retryable: true,
                });
                break;
            }
            let received = self
                .slot(&lane.target)
                .and_then(|slot| slot.tx(|db, object| object.receive(db, &item.message, now)));
            let note = match received {
                Ok(note) => note,
                Err(error) => {
                    let retryable = error.retryable();
                    outcomes.push(ItemOutcome::Failed { error: error.to_string(), retryable });
                    break;
                }
            };
            if let Err(error) = self.journal_note(from, &lane.target, &item.message, &note) {
                outcomes.push(ItemOutcome::Failed { error: error.to_string(), retryable: true });
                break;
            }
            if self.roll(self.faults.lose_ack) {
                outcomes.push(ItemOutcome::Failed {
                    error: "injected fault: acknowledgement lost".into(),
                    retryable: true,
                });
                break;
            }
            outcomes.push(ItemOutcome::Delivered { note });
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
            Note::Applied | Note::Duplicate | Note::Sent => return Ok(()),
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
        Self {
            inner: RefCell::new(Inner {
                model,
                objects: BTreeMap::new(),
                now: EPOCH,
                limits: Limits::default(),
                faults: Faults::default(),
                rng: 0,
                journal: Vec::new(),
                queues: BTreeMap::new(),
                databases: BTreeMap::new(),
            }),
        }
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

    pub fn set_faults(&self, faults: Faults) {
        let mut inner = self.inner.borrow_mut();
        inner.faults = faults;
        inner.rng = faults.seed;
    }

    /// Limits for every object (existing ones are rebuilt; their storage is kept).
    pub fn set_limits(&self, limits: Limits) -> Result<(), HostError> {
        let mut inner = self.inner.borrow_mut();
        inner.limits = limits;
        let model = inner.model.clone();
        for (name, slot) in &mut inner.objects {
            slot.object = Object::from_name(model.clone(), name)?.with_limits(limits);
        }
        Ok(())
    }

    /// Deploy a new version of the model over the same storage (objects it no longer hosts are
    /// dropped, as a renamed aggregate's Durable Objects would be orphaned).
    pub fn upgrade(&self, model: Model) {
        let mut inner = self.inner.borrow_mut();
        let model = Arc::new(model);
        let limits = inner.limits;
        let objects = std::mem::take(&mut inner.objects);
        for (name, mut slot) in objects {
            if let Ok(object) = Object::from_name(model.clone(), &name) {
                slot.object = object.with_limits(limits);
                inner.objects.insert(name, slot);
            }
        }
        inner.model = model;
    }

    /// Send a command through the front door.
    pub fn send(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let now = inner.now;
        let response = inner.slot(&name)?.tx(|db, object| object.handle(db, request, now))?;
        inner.journal_response(&name, target, &request.command, &response, Origin::Client)?;
        Ok(response)
    }

    /// Append already-decided events to an aggregate (fans out to views, never to policies).
    pub fn record(
        &self,
        stream: &StreamId,
        events: &[Json],
        meta: &SendMeta,
    ) -> Result<CommandResponse, HostError> {
        let mut inner = self.inner.borrow_mut();
        let target = Address::aggregate(&stream.aggregate, &stream.id);
        let name = inner.model.object_name(&target);
        let now = inner.now;
        let response = inner.slot(&name)?.tx(|db, object| object.record(db, events, meta, now))?;
        inner.journal_response(&name, &target, "$record", &response, Origin::Seed)?;
        Ok(response)
    }

    pub fn read(&self, target: &Address) -> Result<Snapshot, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        inner.slot(&name)?.tx(|db, object| object.read(db).map(Applied::new))
    }

    /// Read a view key after `token` (see [`Token`]): run alarms, earliest first, only until the
    /// key has applied what the token says it was sent. `caught_up` is false if nothing was left
    /// to run first (the deliveries were dead-lettered).
    pub fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, MemoryError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let mut alarms = 0;
        let caught_up = loop {
            if inner.slot(&name)?.tx(|db, object| object.caught_up(db, token).map(Applied::new))? {
                break true;
            }
            let Some(next) = inner.next_due() else { break false };
            alarms += 1;
            if alarms >= MAX_ALARMS {
                return Err(MemoryError::NotSettling(alarms));
            }
            inner.run_alarm(&next)?;
        };
        let snapshot = inner.slot(&name)?.tx(|db, object| object.read(db).map(Applied::new))?;
        Ok(ReadAfter { snapshot, caught_up })
    }

    /// Every event of an aggregate instance.
    pub fn events(&self, stream: &StreamId) -> Result<Vec<StoredEvent>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(&Address::aggregate(&stream.aggregate, &stream.id));
        inner.slot(&name)?.tx(|db, object| object.events(db, 0, usize::MAX).map(Applied::new))
    }

    /// Run due alarms (advancing the virtual clock to backed-off ones) until nothing is pending.
    pub fn settle(&self) -> Result<Settled, MemoryError> {
        let mut inner = self.inner.borrow_mut();
        let mut settled = Settled::default();
        while let Some(name) = inner.next_due() {
            if settled.alarms >= MAX_ALARMS {
                return Err(MemoryError::NotSettling(settled.alarms));
            }
            settled.alarms += 1;
            settled.delivered += inner.run_alarm(&name)?;
        }
        Ok(settled)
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

    /// Query the stand-in for D1 database `name`; rows come back as JSON objects.
    pub fn query(
        &self,
        name: &str,
        sql: &str,
        params: impl IntoIterator<Item = SqlArg>,
    ) -> Result<Vec<Json>, MemoryError> {
        let mut inner = self.inner.borrow_mut();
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

    pub fn journal_len(&self) -> usize {
        self.inner.borrow().journal.len()
    }

    /// Journal entries from position `start` on.
    pub fn journal_since(&self, start: usize) -> Vec<JournalEntry> {
        self.inner.borrow().journal.get(start..).map(<[_]>::to_vec).unwrap_or_default()
    }
}
