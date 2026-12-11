use std::{cell::Cell, sync::Arc};

use crucible_core::{
    Address, AggregateKit, ConsumerKit, EventMeta, HandleInput, Handled, Json, Message, Millis,
    Model, ObjectKind, Outgoing, RecordInput, SendMeta, StoredEvent, StreamId, check_command_id,
    fingerprint,
};

use crate::{
    CommandRequest, CommandResponse, DeadLetter, DeliverItem, DrainPlan, DrainSummary, HostError,
    Lane, LaneReport, Note, Receipt, Row, SCHEMA_VERSION, Snapshot, SqlConn, SqlValue, Token,
    schema::{STATEMENTS, UPGRADES},
};

const DRAIN_JOB: &str = "drain";
/// Deletes receipts older than the retention window.
const PRUNE_JOB: &str = "prune";
/// Receipts deleted per prune run (more are left for the next alarm).
const PRUNE_BATCH: u64 = 5_000;
const HOUR: Millis = 60 * 60 * 1_000;
/// Command name used to fingerprint `record` calls (`$` cannot appear in registered names).
const RECORD_COMMAND: &str = "$record";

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
    /// Largest JSON value (state, event, reply) stored in one row. DO SQLite caps rows at 2 MB.
    pub max_value_bytes: usize,
    /// How long an aggregate keeps a command's receipt. A command sent again within it returns
    /// the original receipt; after it, the command is decided again. Never shorter than the
    /// outbox's retry window (see [`Limits::retention`]).
    pub receipt_retention: Millis,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            lanes: 6,
            rows_per_lane: 128,
            max_attempts: 10,
            base_backoff: 1_000,
            max_backoff: 5 * 60 * 1_000,
            max_value_bytes: 1_900_000,
            receipt_retention: 30 * 24 * HOUR,
        }
    }
}

impl Limits {
    fn backoff(&self, attempts: u32) -> Millis {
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
    ready: Cell<bool>,
}

impl Object {
    pub fn new(model: Arc<Model>, address: Address) -> Result<Self, HostError> {
        let name = model.object_name(&address);
        if !model.contains(&address) {
            return Err(HostError::UnknownObject(name));
        }
        Ok(Self { model, address, name, limits: Limits::default(), ready: Cell::new(false) })
    }

    /// Build the object an incoming object name refers to.
    pub fn from_name(model: Arc<Model>, object_name: &str) -> Result<Self, HostError> {
        let address = model
            .parse_object_name(object_name)
            .ok_or_else(|| HostError::UnknownObject(object_name.to_string()))?;
        Self::new(model, address)
    }

    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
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
    }

    // -----------------------------------------------------------------------------------------
    // Commands
    // -----------------------------------------------------------------------------------------

    /// Handle a command sent to this aggregate by a caller (not by a policy: those arrive through
    /// [`Object::receive`] with ids in the reserved namespace, which callers may not use).
    pub fn handle(
        &self,
        conn: &dyn SqlConn,
        request: &CommandRequest,
        now: Millis,
    ) -> Result<Applied<CommandResponse>, HostError> {
        check_command_id(&request.meta.command_id)?;
        self.guard(|| {
            self.handle_parts(conn, &request.command, &request.payload, &request.meta, now)
        })
    }

    /// Append already-decided events (imports, story `given`). Idempotent by `meta.command_id`.
    pub fn record(
        &self,
        conn: &dyn SqlConn,
        events: &[Json],
        meta: &SendMeta,
        now: Millis,
    ) -> Result<Applied<CommandResponse>, HostError> {
        check_command_id(&meta.command_id)?;
        self.guard(|| {
            let kit = self.aggregate_kit()?;
            self.prepare(conn)?;
            let batch = Json::Array(events.to_vec());
            let print = fingerprint(kit.name(), RECORD_COMMAND, &batch, &meta.context);
            if let Some(response) = self.check_receipt(conn, &meta.command_id, &print)? {
                return Ok(Applied::new(response));
            }
            let current = self.load_aggregate(conn, kit)?;
            let commit = kit.record(RecordInput {
                id: &self.address.key,
                state: Some(&current.state),
                version: current.version,
                events,
                meta,
                now,
            })?;
            self.persist(conn, current.version, commit, &meta.command_id, &print, now)
        })
    }

    fn handle_parts(
        &self,
        conn: &dyn SqlConn,
        command: &str,
        payload: &Json,
        meta: &SendMeta,
        now: Millis,
    ) -> Result<Applied<CommandResponse>, HostError> {
        let kit = self.aggregate_kit()?;
        self.prepare(conn)?;
        let print = fingerprint(kit.name(), command, payload, &meta.context);
        if let Some(response) = self.check_receipt(conn, &meta.command_id, &print)? {
            return Ok(Applied::new(response));
        }
        let current = self.load_aggregate(conn, kit)?;
        let handled = kit.handle(HandleInput {
            id: &self.address.key,
            state: Some(&current.state),
            version: current.version,
            command,
            payload,
            meta,
            now,
        })?;
        match handled {
            // Nothing written (a refold above may persist; it is idempotent).
            Handled::Rejected { rejection } => {
                Ok(Applied::new(CommandResponse::Rejected { rejection }))
            }
            Handled::Accepted(commit) => {
                self.persist(conn, current.version, commit, &meta.command_id, &print, now)
            }
        }
    }

    fn check_receipt(
        &self,
        conn: &dyn SqlConn,
        command_id: &str,
        print: &str,
    ) -> Result<Option<CommandResponse>, HostError> {
        let rows = conn.query(
            "SELECT fingerprint, version, events, reply, at, token FROM crucible_receipts WHERE command_id = ?1",
            &[command_id.into()],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "receipt");
        if cols.str(0)? != print {
            return Ok(Some(CommandResponse::CommandIdReused {
                command_id: command_id.to_string(),
            }));
        }
        Ok(Some(CommandResponse::Accepted {
            receipt: Receipt {
                stream: self.stream()?,
                command_id: command_id.to_string(),
                version: cols.u64(1)?,
                events: cols.u64(2)?,
                reply: cols.json(3)?,
                at: cols.u64(4)?,
                duplicate: true,
                token: cols.str(5)?.to_string(),
            },
        }))
    }

    fn persist(
        &self,
        conn: &dyn SqlConn,
        before: u64,
        commit: crucible_core::Commit,
        command_id: &str,
        print: &str,
        now: Millis,
    ) -> Result<Applied<CommandResponse>, HostError> {
        let state = self.encode("state", &commit.state)?;
        // The fence: a single-writer object should never see this fail, but if two writers ever
        // race (a platform bug), one of them must lose rather than fork the stream.
        let fenced = conn.query(
            "UPDATE crucible_meta SET version = ?1, state = ?2 WHERE id = 1 AND version = ?3 RETURNING version",
            &[SqlValue::int(commit.version), state.into(), SqlValue::int(before)],
        )?;
        if fenced.is_empty() {
            return Err(HostError::Conflict { expected: before });
        }
        for event in &commit.events {
            conn.exec(
                "INSERT INTO crucible_events (seq, kind, rev, payload, command_id, correlation_id, at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                &[
                    SqlValue::int(event.seq),
                    event.kind.as_str().into(),
                    event.rev.into(),
                    self.encode("event", &event.payload)?.into(),
                    event.meta.command_id.as_str().into(),
                    event.meta.correlation_id.as_str().into(),
                    SqlValue::int(event.meta.at),
                ],
            )?;
        }
        let events = commit.events.len() as u64;
        let token = Token::of_outbox(&commit.outbox).encode();
        conn.exec(
            "INSERT INTO crucible_receipts (command_id, fingerprint, version, events, reply, at, token)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            &[
                command_id.into(),
                print.into(),
                SqlValue::int(commit.version),
                SqlValue::int(events),
                self.encode("reply", &commit.reply)?.into(),
                SqlValue::int(now),
                token.as_str().into(),
            ],
        )?;
        let scheduled = conn.query(
            "INSERT INTO crucible_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO NOTHING RETURNING due_at",
            &[PRUNE_JOB.into(), SqlValue::int(now.saturating_add(self.limits.retention()))],
        )?;
        let alarm = match self.enqueue(conn, &commit.outbox, now)? {
            None if !scheduled.is_empty() => self.next_alarm(conn)?,
            alarm => alarm,
        };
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
                    token,
                },
            },
            alarm,
        })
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
        self.guard(|| match (self.address.kind, message) {
            (ObjectKind::Aggregate, Message::Command { command, payload, meta }) => {
                let applied = self.handle_parts(conn, command, payload, meta, now)?;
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
            (ObjectKind::View | ObjectKind::Policy, Message::Event { source, event }) => {
                self.consume(conn, source, event, now)
            }
            (_, Message::Command { .. }) => {
                Err(HostError::WrongMessage { object: self.name.clone(), message: "a command" })
            }
            (_, Message::Event { .. }) => {
                Err(HostError::WrongMessage { object: self.name.clone(), message: "an event" })
            }
            (_, Message::Enqueue { .. }) => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "a queue message",
            }),
            (_, Message::Project { .. }) => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "projection statements",
            }),
        })
    }

    fn consume(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        event: &StoredEvent,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        let kit = self.consumer_kit()?;
        self.prepare(conn)?;
        let current = self.load_consumer(conn, kit)?;
        let source_text = source.to_string();
        let checkpoint = conn.query(
            "SELECT seq FROM crucible_checkpoints WHERE source = ?1",
            &[source_text.as_str().into()],
        )?;
        if let Some(row) = checkpoint.first()
            && event.seq <= Cols::new(row, "checkpoint").u64(0)?
        {
            return Ok(Applied::new(Note::Duplicate));
        }

        let mut state = current.state;
        let outgoing = kit.apply(&self.address.key, &mut state, source, event)?;
        if kit.kind() == ObjectKind::View {
            let stored = serde_json::to_string(event).map_err(HostError::corrupt)?;
            conn.exec(
                "INSERT INTO crucible_inbox (source, seq, event) VALUES (?1, ?2, ?3)",
                &[source_text.as_str().into(), SqlValue::int(event.seq), stored.into()],
            )?;
        }
        conn.exec(
            "UPDATE crucible_meta SET version = version + 1, state = ?1 WHERE id = 1",
            &[self.encode("state", &state)?.into()],
        )?;
        conn.exec(
            "INSERT INTO crucible_checkpoints (source, seq) VALUES (?1, ?2)
             ON CONFLICT (source) DO UPDATE SET seq = excluded.seq",
            &[source_text.into(), SqlValue::int(event.seq)],
        )?;
        let alarm = self.enqueue(conn, &outgoing, now)?;
        Ok(Applied { value: Note::Applied, alarm })
    }

    // -----------------------------------------------------------------------------------------
    // Outbox and drain
    // -----------------------------------------------------------------------------------------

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
            let body = serde_json::to_string(&outgoing.message).map_err(HostError::corrupt)?;
            conn.exec(
                "INSERT INTO crucible_outbox (target, body, attempts, next_at) VALUES (?1, ?2, 0, ?3)",
                &[self.model.target_name(&outgoing.target).into(), body.into(), SqlValue::int(now)],
            )?;
        }
        conn.exec(
            "INSERT INTO crucible_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = MIN(due_at, excluded.due_at)",
            &[DRAIN_JOB.into(), SqlValue::int(now)],
        )?;
        self.next_alarm(conn)
    }

    fn next_alarm(&self, conn: &dyn SqlConn) -> Result<Option<Millis>, HostError> {
        let rows = conn.query("SELECT MIN(due_at) FROM crucible_jobs", &[])?;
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
            // A lane is due when its *head* is due: later rows never overtake a backed-off head.
            let heads = conn.query(
                "SELECT o.target FROM crucible_outbox o
                 WHERE o.id = (SELECT MIN(i.id) FROM crucible_outbox i WHERE i.target = o.target)
                   AND o.next_at <= ?1
                 ORDER BY o.id LIMIT ?2",
                &[SqlValue::int(now), SqlValue::int(self.limits.lanes as u64)],
            )?;
            let mut plan = DrainPlan::default();
            for head in &heads {
                let target = Cols::new(head, "outbox head").str(0)?.to_string();
                let rows = conn.query(
                    "SELECT id, body FROM crucible_outbox WHERE target = ?1 ORDER BY id LIMIT ?2",
                    &[target.as_str().into(), SqlValue::int(self.limits.rows_per_lane as u64)],
                )?;
                let mut items = Vec::with_capacity(rows.len());
                for row in &rows {
                    let cols = Cols::new(row, "outbox row");
                    items.push(DeliverItem { id: cols.i64(0)?, message: cols.decode(1)? });
                }
                plan.lanes.push(Lane { target, items });
            }
            Ok(Applied::new(plan))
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
                for id in &report.delivered {
                    conn.exec("DELETE FROM crucible_outbox WHERE id = ?1", &[(*id).into()])?;
                    summary.delivered += 1;
                }
                let Some(failure) = &report.failure else { continue };
                let rows = conn.query(
                    "SELECT target, body, attempts FROM crucible_outbox WHERE id = ?1",
                    &[failure.id.into()],
                )?;
                let Some(row) = rows.first() else { continue };
                let cols = Cols::new(row, "outbox row");
                let attempts = u32::try_from(cols.u64(2)?).unwrap_or(u32::MAX).saturating_add(1);
                if !failure.retryable || attempts >= self.limits.max_attempts {
                    let (target, body) = (cols.str(0)?.to_string(), cols.str(1)?.to_string());
                    conn.exec(
                        "INSERT INTO crucible_dead (target, body, attempts, error, at)
                         VALUES (?1, ?2, ?3, ?4, ?5)",
                        &[
                            target.as_str().into(),
                            body.as_str().into(),
                            attempts.into(),
                            failure.error.as_str().into(),
                            SqlValue::int(now),
                        ],
                    )?;
                    conn.exec("DELETE FROM crucible_outbox WHERE id = ?1", &[failure.id.into()])?;
                    summary.dead.push(DeadLetter {
                        target,
                        message: serde_json::from_str(&body).unwrap_or(Json::String(body)),
                        attempts,
                        error: failure.error.clone(),
                    });
                } else {
                    conn.exec(
                        "UPDATE crucible_outbox SET attempts = ?1, next_at = ?2, last_error = ?3 WHERE id = ?4",
                        &[
                            attempts.into(),
                            SqlValue::int(now.saturating_add(self.limits.backoff(attempts))),
                            failure.error.as_str().into(),
                            failure.id.into(),
                        ],
                    )?;
                    summary.retrying += 1;
                }
            }

            let next = conn.query(
                "SELECT MIN(o.next_at), (SELECT COUNT(*) FROM crucible_outbox) FROM crucible_outbox o
                 WHERE o.id = (SELECT MIN(i.id) FROM crucible_outbox i WHERE i.target = o.target)",
                &[],
            )?;
            let row = next.first().ok_or_else(|| HostError::corrupt("outbox summary"))?;
            let cols = Cols::new(row, "outbox summary");
            summary.remaining = cols.u64(1)?;
            summary.pruned = self.prune_receipts(conn, now)?;
            match cols.get(0)? {
                SqlValue::Null => conn.exec("DELETE FROM crucible_jobs WHERE name = ?1", &[DRAIN_JOB.into()])?,
                value => {
                    let due = value.as_u64().ok_or_else(|| HostError::corrupt("outbox next_at"))?;
                    conn.exec(
                        "INSERT INTO crucible_jobs (name, due_at) VALUES (?1, ?2)
                         ON CONFLICT (name) DO UPDATE SET due_at = excluded.due_at",
                        &[DRAIN_JOB.into(), SqlValue::int(due.max(now))],
                    )?;
                }
            }
            Ok(Applied { value: summary, alarm: self.next_alarm(conn)? })
        })
    }

    /// If the prune job is due: delete receipts past the retention window (a batch at a time),
    /// then schedule the job for when the oldest remaining one expires.
    fn prune_receipts(&self, conn: &dyn SqlConn, now: Millis) -> Result<u64, HostError> {
        let job =
            conn.query("SELECT due_at FROM crucible_jobs WHERE name = ?1", &[PRUNE_JOB.into()])?;
        let Some(row) = job.first() else { return Ok(0) };
        if Cols::new(row, "prune job").u64(0)? > now {
            return Ok(0);
        }
        let retention = self.limits.retention();
        let deleted = conn.query(
            "DELETE FROM crucible_receipts WHERE command_id IN (
                 SELECT command_id FROM crucible_receipts WHERE at <= ?1 ORDER BY at LIMIT ?2
             ) RETURNING command_id",
            &[SqlValue::int(now.saturating_sub(retention)), SqlValue::int(PRUNE_BATCH)],
        )?;
        let oldest = conn.query("SELECT MIN(at) FROM crucible_receipts", &[])?;
        match oldest.first().and_then(|row| row.first()) {
            None | Some(SqlValue::Null) => {
                conn.exec("DELETE FROM crucible_jobs WHERE name = ?1", &[PRUNE_JOB.into()])?;
            }
            Some(value) => {
                let at = value.as_u64().ok_or_else(|| HostError::corrupt("receipt at"))?;
                conn.exec(
                    "UPDATE crucible_jobs SET due_at = ?1 WHERE name = ?2",
                    &[SqlValue::int(at.saturating_add(retention).max(now)), PRUNE_JOB.into()],
                )?;
            }
        }
        Ok(deleted.len() as u64)
    }

    // -----------------------------------------------------------------------------------------
    // Reads
    // -----------------------------------------------------------------------------------------

    /// Current state. An object that was never written reads as its initial state, version 0,
    /// and is not created.
    pub fn read(&self, conn: &dyn SqlConn) -> Result<Snapshot, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Snapshot { version: 0, state: self.initial_state()? });
            }
            self.prepare(conn)?;
            let current = match self.address.kind {
                ObjectKind::Aggregate => self.load_aggregate(conn, self.aggregate_kit()?)?,
                ObjectKind::View | ObjectKind::Policy => {
                    self.load_consumer(conn, self.consumer_kit()?)?
                }
            };
            Ok(Snapshot { version: current.version, state: current.state })
        })
    }

    /// Whether this view key has applied everything `token` says it was sent. True for keys the
    /// token never reached, and for objects that are not views.
    pub fn caught_up(&self, conn: &dyn SqlConn, token: &Token) -> Result<bool, HostError> {
        self.guard(|| {
            let marks = token.marks_for(&self.address);
            if marks.is_empty() {
                return Ok(true);
            }
            if !self.exists(conn)? {
                return Ok(false);
            }
            for (source, seq) in marks {
                let rows = conn.query(
                    "SELECT seq FROM crucible_checkpoints WHERE source = ?1",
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
                "SELECT seq, kind, rev, payload, command_id, correlation_id, at FROM crucible_events
                 WHERE seq > ?1 ORDER BY seq LIMIT ?2",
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
            let rows = conn.query(
                "SELECT target, body, attempts, error FROM crucible_dead ORDER BY id",
                &[],
            )?;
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
            let rows = conn.query("SELECT COUNT(*) FROM crucible_outbox", &[])?;
            let row = rows.first().ok_or_else(|| HostError::corrupt("outbox count"))?;
            Cols::new(row, "outbox count").u64(0)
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

    fn stream(&self) -> Result<StreamId, HostError> {
        self.address.stream().ok_or_else(|| HostError::UnknownObject(self.name.clone()))
    }

    fn initial_state(&self) -> Result<Json, HostError> {
        Ok(match self.address.kind {
            ObjectKind::Aggregate => self.aggregate_kit()?.initial()?,
            ObjectKind::View | ObjectKind::Policy => {
                self.consumer_kit()?.initial(&self.address.key)?
            }
        })
    }

    fn state_rev(&self) -> Result<u32, HostError> {
        Ok(match self.address.kind {
            ObjectKind::Aggregate => self.aggregate_kit()?.state_rev(),
            ObjectKind::View | ObjectKind::Policy => self.consumer_kit()?.rev(),
        })
    }

    fn encode(&self, what: &str, value: &Json) -> Result<String, HostError> {
        let text = serde_json::to_string(value).map_err(HostError::corrupt)?;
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
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'crucible_meta'",
            &[],
        )?;
        Ok(!rows.is_empty())
    }

    /// Create tables and the identity row on first touch; check identity afterwards.
    fn prepare(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        if self.ready.get() {
            return Ok(());
        }
        for statement in STATEMENTS {
            conn.exec(statement, &[])?;
        }
        let rows = conn
            .query("SELECT schema, model, kind, name, key FROM crucible_meta WHERE id = 1", &[])?;
        match rows.first() {
            None => {
                conn.exec(
                    "INSERT INTO crucible_meta (id, schema, model, kind, name, key, version, state, state_rev)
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
                    for (_, statements) in UPGRADES.iter().filter(|(to, _)| *to > schema) {
                        for statement in *statements {
                            conn.exec(statement, &[])?;
                        }
                    }
                    conn.exec(
                        "UPDATE crucible_meta SET schema = ?1 WHERE id = 1",
                        &[SCHEMA_VERSION.into()],
                    )?;
                }
            }
        }
        self.ready.set(true);
        Ok(())
    }

    fn load(&self, conn: &dyn SqlConn) -> Result<Meta, HostError> {
        let rows =
            conn.query("SELECT version, state, state_rev FROM crucible_meta WHERE id = 1", &[])?;
        let row = rows.first().ok_or_else(|| HostError::corrupt("missing meta row"))?;
        let cols = Cols::new(row, "meta");
        Ok(Meta {
            version: cols.u64(0)?,
            state: cols.json(1)?,
            state_rev: u32::try_from(cols.u64(2)?).unwrap_or(u32::MAX),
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
            let rows = conn.query(
                "SELECT seq, kind, rev, payload, command_id, correlation_id, at FROM crucible_events ORDER BY seq",
                &[],
            )?;
            let events = rows.iter().map(event_from_row).collect::<Result<Vec<_>, _>>()?;
            meta.state = kit.refold(&events)?;
            meta.state_rev = kit.state_rev();
            conn.exec(
                "UPDATE crucible_meta SET state = ?1, state_rev = ?2 WHERE id = 1",
                &[self.encode("state", &meta.state)?.into(), meta.state_rev.into()],
            )?;
        }
        Ok(meta)
    }

    /// Load state; a view whose `REV` changed refolds from its inbox.
    fn load_consumer(&self, conn: &dyn SqlConn, kit: &dyn ConsumerKit) -> Result<Meta, HostError> {
        let mut meta = self.load(conn)?;
        if meta.state_rev == kit.rev() {
            return Ok(meta);
        }
        if kit.kind() == ObjectKind::View {
            let mut state = kit.initial(&self.address.key)?;
            let rows = conn.query("SELECT source, event FROM crucible_inbox ORDER BY id", &[])?;
            for row in &rows {
                let cols = Cols::new(row, "inbox");
                let source = StreamId::parse(cols.str(0)?)
                    .ok_or_else(|| HostError::corrupt("inbox source"))?;
                let event: StoredEvent = cols.decode(1)?;
                kit.apply(&self.address.key, &mut state, &source, &event)?;
            }
            meta.state = state;
            meta.version = rows.len() as u64;
        }
        // Policies keep no state to refold, and must never re-react to old events.
        meta.state_rev = kit.rev();
        conn.exec(
            "UPDATE crucible_meta SET version = ?1, state = ?2, state_rev = ?3 WHERE id = 1",
            &[
                SqlValue::int(meta.version),
                self.encode("state", &meta.state)?.into(),
                meta.state_rev.into(),
            ],
        )?;
        Ok(meta)
    }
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
        },
    })
}

/// Typed, bounds-checked column access.
struct Cols<'a> {
    row: &'a [SqlValue],
    what: &'static str,
}

impl<'a> Cols<'a> {
    fn new(row: &'a [SqlValue], what: &'static str) -> Self {
        Self { row, what }
    }

    fn get(&self, index: usize) -> Result<&'a SqlValue, HostError> {
        self.row.get(index).ok_or_else(|| {
            HostError::corrupt(format_args!("{}: missing column {index}", self.what))
        })
    }

    fn u64(&self, index: usize) -> Result<u64, HostError> {
        self.get(index)?.as_u64().ok_or_else(|| {
            HostError::corrupt(format_args!(
                "{}: column {index} is not an unsigned integer",
                self.what
            ))
        })
    }

    fn i64(&self, index: usize) -> Result<i64, HostError> {
        self.get(index)?.as_i64().ok_or_else(|| {
            HostError::corrupt(format_args!("{}: column {index} is not an integer", self.what))
        })
    }

    fn str(&self, index: usize) -> Result<&'a str, HostError> {
        self.get(index)?.as_str().ok_or_else(|| {
            HostError::corrupt(format_args!("{}: column {index} is not text", self.what))
        })
    }

    fn json(&self, index: usize) -> Result<Json, HostError> {
        self.decode(index)
    }

    fn decode<T: serde::de::DeserializeOwned>(&self, index: usize) -> Result<T, HostError> {
        serde_json::from_str(self.str(index)?)
            .map_err(|e| HostError::corrupt(format_args!("{}: column {index}: {e}", self.what)))
    }
}
