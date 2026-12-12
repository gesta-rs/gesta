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
    Applied, Archive, CommandRequest, CommandResponse, DeadLetter, HistoryEntry, HistoryPage,
    HostError, ItemOutcome, Lane, LaneReport, Limits, Note, Object, ReadAfter, Receipt, RefoldStep,
    SegmentRef, Snapshot, Token, projections,
};

use crate::{
    EPOCH, SqliteConn,
    archive::{ArchiveFaults, MemoryArchive},
    d1::FakeD1,
};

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
    /// The object's clock when this slot was last handed out ([`Inner::slot`]).
    now: Millis,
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
    /// How far each object's clock is from `now` (ms; negative is behind), by object name.
    skew: BTreeMap<String, i64>,
    /// The stand-in for the model's archive bucket (one per model, as on Cloudflare).
    archive: MemoryArchive,
    /// Background steps run so far ([`Inner::step`]).
    steps: usize,
    /// The step an injected crash strikes, and where.
    crash: Option<(usize, Crash)>,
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
        let slot = match self.objects.entry(name.to_string()) {
            btree_map::Entry::Occupied(entry) => entry.into_mut(),
            btree_map::Entry::Vacant(entry) => {
                let object = Object::from_name(self.model.clone(), name)?.with_limits(self.limits);
                let db = SqliteConn::open_in_memory()?;
                entry.insert(Slot { db, object, alarm: None, now })
            }
        };
        slot.now = now;
        Ok(slot)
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
    fn next_due(&mut self, until: Option<Millis>) -> Option<String> {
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
            let busy = self
                .slot(&name)
                .and_then(|slot| slot.tx(|db, object| object.busy(db).map(Applied::new)))
                .unwrap_or(false);
            if busy && until.is_none_or(|until| at <= until) {
                self.now = at;
                return Some(name);
            }
        }
        None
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
        let object = Object::from_name(self.model.clone(), name)?.with_limits(self.limits);
        let now = self.now;
        let slot = self.slot(name)?;
        slot.object = object;
        slot.alarm = Some(now);
        Ok(None)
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
                        .unwrap_or_else(|| Err(crucible_host::ArchiveError("would wait".into())))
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
        // A crash during the refold ends the alarm there.
        if self.run_refold(name)? {
            self.run_archive(name)?;
        }
        Ok(summary.delivered)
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
                        read.unwrap_or_else(|| {
                            Err(crucible_host::ArchiveError("would wait".into()))
                        })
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
        let now = self.clock(&lane.target);
        let mut outcomes = Vec::with_capacity(lane.items.len());
        for item in &lane.items {
            if self.roll(self.faults.fail_delivery) {
                outcomes.push(ItemOutcome::failed("injected fault: delivery failed", true));
                break;
            }
            let received = self
                .slot(&lane.target)
                .and_then(|slot| slot.tx(|db, object| object.receive(db, &item.message, now)));
            let note = match received {
                Ok(note) => note,
                Err(error) => {
                    outcomes.push(ItemOutcome::from_error(&error));
                    break;
                }
            };
            if let Err(error) = self.journal_note(from, &lane.target, &item.message, &note) {
                outcomes.push(ItemOutcome::failed(error.to_string(), true));
                break;
            }
            if self.roll(self.faults.lose_ack) {
                outcomes.push(ItemOutcome::failed("injected fault: acknowledgement lost", true));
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
                skew: BTreeMap::new(),
                archive: MemoryArchive::default(),
                steps: 0,
                crash: None,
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

    /// Skew one object's wall clock by `millis` from everyone else's (negative: behind). It
    /// commits and applies by that clock; causal stamps ([`crucible_core::hlc`]) keep causes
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
        let now = inner.clock(&name);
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
        let now = inner.clock(&name);
        let response = inner.slot(&name)?.tx(|db, object| object.record(db, events, meta, now))?;
        inner.journal_response(&name, &target, "$record", &response, Origin::Seed)?;
        Ok(response)
    }

    /// [`Memory::record`] for history written by older code: each event as stored, with its kind
    /// and revision. Stored as given; upcast whenever it is read.
    pub fn record_stored(
        &self,
        stream: &StreamId,
        events: &[(String, u32, Json)],
        meta: &SendMeta,
    ) -> Result<CommandResponse, HostError> {
        let mut inner = self.inner.borrow_mut();
        let target = Address::aggregate(&stream.aggregate, &stream.id);
        let name = inner.model.object_name(&target);
        let now = inner.clock(&name);
        let payloads: Vec<Json> = events.iter().map(|(_, _, payload)| payload.clone()).collect();
        let stored_as: Vec<(String, u32)> =
            events.iter().map(|(kind, rev, _)| (kind.clone(), *rev)).collect();
        let response = inner
            .slot(&name)?
            .tx(|db, object| object.record_stored(db, &payloads, &stored_as, meta, now))?;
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
    /// to run first (the deliveries were dead-lettered), or at once, running nothing, for an
    /// overflowed token ([`Token::overflowed`]).
    pub fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, MemoryError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let mut alarms = 0;
        let caught_up = loop {
            if inner.slot(&name)?.tx(|db, object| object.caught_up(db, token).map(Applied::new))? {
                break true;
            }
            if token.overflowed() {
                break false;
            }
            let Some(next) = inner.next_due(None) else { break false };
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

    pub fn set_archive_faults(&self, faults: ArchiveFaults) {
        self.inner.borrow().archive.set_faults(faults);
    }

    /// Crash the isolate at background step `step` (counted from this memory's start, as
    /// [`Memory::steps`] counts): every archive and refold transaction, and every archive write
    /// and read, is a step. The object restarts with its storage intact and its alarm retried.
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

    /// Bytes of storage the object at `target` uses ([`crucible_host::SqlConn::database_size`]).
    pub fn storage(&self, target: &Address) -> Result<u64, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let slot = inner.slot(&name)?;
        Ok(crucible_host::SqlConn::database_size(&slot.db)?)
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
