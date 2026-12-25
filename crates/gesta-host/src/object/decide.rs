//! Decisions, at the objects they involve ([`crate::decision`]): the primary's hold, commit and
//! abort, the participant's read, prepare and outcome, and the two jobs that finish what a
//! request left: the primary's `decide` and the participant's `ask`.

use std::borrow::Cow;

use std::collections::BTreeMap;

use gesta_core::{
    Address, DecideInput, Decided, DecisionRead, DecisionTag, Group, Member, Message, Millis,
    ObjectKind, Outgoing, RecordInput, SendMeta, Span, check_command_id, fingerprint, hlc,
};

use super::{Applied, Cols, Ingressing, Object, Persisting};
use crate::decision::{
    DecideRequest, DecisionJobs, DecisionPlan, Finished, Hold, InstanceRead, Prepare,
    PrepareAnswer, ReadAnswer, Sender, Verdict,
};
use crate::ingress;
use crate::schema::TableGroup;
use crate::{HostError, Note, Part, SqlConn, SqlValue, Token};

/// The primary's job: finish an attempt its request left (prepare, then commit or abort).
pub(crate) const DECIDE_JOB: &str = "decide";
/// A participant's job: ask the primary about an intent held past [`crate::Limits::hold_timeout`].
pub(crate) const ASK_JOB: &str = "ask";
/// The lane of a participant's outcomes, at the primary: `decide:{participant}`. Never
/// dead-lettered: a participant without its outcome stays held.
pub(crate) const DECIDED_LANE: &str = "decide:";

/// What a fingerprint names a decision's command by, where a command's names its aggregate.
const DECISION_PRINT: &str = "$decision";

/// What the primary keeps of an attempt: its plan only while it is held.
enum Kept {
    Held(Box<DecisionPlan>),
    /// Its receipt is under `command_id`.
    Committed {
        command_id: String,
    },
    Aborted,
}

impl Object {
    /// Read this instance for a decision (`/decision/read`): its state, version and clock, or
    /// `Held` while it takes part in another attempt. Never creates storage: an instance never
    /// written reads as `None` at version 0.
    pub fn decision_read(
        &self,
        conn: &dyn SqlConn,
        _now: Millis,
    ) -> Result<Applied<ReadAnswer>, HostError> {
        self.guard(|| {
            let kit = self.aggregate_kit()?;
            if !self.exists(conn)? {
                return Ok(Applied::new(ReadAnswer::Read { state: None, version: 0, hlc: 0 }));
            }
            self.prepare(conn)?;
            if self.is_held(conn)? {
                return Ok(Applied::new(ReadAnswer::Held));
            }
            self.refuse_if_rewriting(conn)?;
            let current = self.load_aggregate(conn, kit)?;
            Ok(Applied::new(ReadAnswer::Read {
                state: Some(current.state),
                version: current.version,
                hlc: current.hlc,
            }))
        })
    }

    /// Decide and hold, at the primary, in one transaction: check the receipt, read this
    /// instance, decide against it and the participants' `reads`, and keep the plan, holding
    /// this instance until the commit or an abort. Arms the `decide` job, which finishes the
    /// attempt if its request does not.
    ///
    /// `reads` is `None` when a participant answered `Held`: the hold then answers a stored
    /// receipt or a pending attempt, and otherwise `Held`, writing nothing.
    ///
    /// A client's named subjects' keys come from the platform, as for a command; `Sealed::own`
    /// is refused with 400: a decision has no one instance to own a value. The model's own
    /// decisions ([`Sender::Model`]) carry boxes only.
    pub fn hold_decision(
        &self,
        conn: &dyn SqlConn,
        request: &DecideRequest,
        reads: Option<&[InstanceRead]>,
        from: Sender<'_>,
        now: Millis,
    ) -> Result<Applied<Hold>, HostError> {
        let kit = self.model.decision(&request.decision).ok_or_else(|| {
            HostError::Kit(gesta_core::KitError::UnknownCommand {
                aggregate: "decisions".into(),
                command: request.decision.clone(),
            })
        })?;
        let meta = &request.meta;
        let (plan, keys) = match from {
            Sender::Client(keys) => {
                let plan = self.plan(&request.payload)?;
                if plan.own() {
                    return Err(HostError::Sealed(gesta_core::SealedError::Malformed(
                        "a decision's command seals under named subjects only",
                    )));
                }
                self.admit(meta, now)?;
                (Cow::Owned(plan), keys)
            }
            Sender::Model => (Cow::Borrowed(&ingress::NO_PLAN), &ingress::NO_KEYS),
        };
        self.guard(|| {
            let own = self.aggregate_kit()?;
            self.prepare(conn)?;
            let command = Ingressing { payload: &request.payload, plan: &plan, keys };
            let sealing = self.sealing(conn, command.plan, command.keys)?;
            let view = sealing.view(command.payload)?;
            let print = fingerprint(DECISION_PRINT, &request.decision, &view, &meta.context);
            let command_id = request.meta.command_id.as_str();
            if let Some(response) = self.check_receipt(conn, command_id, Some(&print))? {
                return Ok(Applied::new(Hold::Answered(response)));
            }
            let pending = self.query_in(
                conn,
                TableGroup::Decisions,
                "SELECT 1 FROM gesta_decisions WHERE command_id = ?1 AND state = 'held'",
                &[command_id.into()],
            )?;
            if !pending.is_empty() {
                return Ok(Applied::new(Hold::Pending));
            }
            self.refuse_if_rewriting(conn)?;
            let reads = match reads {
                Some(reads) if !self.is_held(conn)? => reads,
                _ => return Ok(Applied::new(Hold::Held)),
            };
            self.check_storage(conn)?;
            let payload = sealing.seal(self, command.payload, command_id)?;
            let current = self.load_aggregate(conn, own)?;

            // Every instance, as `involves` names them; this one first by name.
            let addresses = kit.involves(&payload)?;
            let mut names: Vec<(String, &Address)> = addresses
                .iter()
                .map(|address| (self.model.object_name(address), address))
                .collect();
            names.sort_by(|a, b| a.0.cmp(&b.0));
            let others = names.get(1..).unwrap_or_default();
            if names.first().map(|(name, _)| name.as_str()) != Some(self.name.as_str())
                || others.len() != reads.len()
                || others.iter().zip(reads).any(|((name, _), read)| *name != read.object)
            {
                return Err(HostError::WrongMessage {
                    object: self.name.clone(),
                    message: "a decision it is not the primary of, or reads of other instances",
                });
            }
            let read_of = |address: &Address| -> DecisionRead {
                let name = self.model.object_name(address);
                match reads.iter().find(|read| read.object == name) {
                    Some(read) => DecisionRead {
                        address: address.clone(),
                        state: read.state.clone(),
                        version: read.version,
                    },
                    None => DecisionRead {
                        address: address.clone(),
                        state: Some(current.state.clone()),
                        version: current.version,
                    },
                }
            };
            let decision_reads: Vec<DecisionRead> = addresses.iter().map(read_of).collect();
            let decided =
                kit.decide(DecideInput { payload: &payload, reads: &decision_reads, meta, now })?;
            let (parts, reply) = match decided {
                // Nothing written: the rejection stands once the request has read again.
                Decided::Rejected { rejection } => {
                    return Ok(Applied::new(Hold::Rejected { rejection }));
                }
                Decided::Accepted { parts, reply } => (parts, reply),
            };

            // Stamps follow every clock read and the caller's, consecutive across the parts.
            let clock = reads.iter().map(|read| read.hlc).fold(current.hlc, u64::max);
            let mut stamp = hlc::next(now, clock, meta.hlc);
            let mut token = Token::new();
            let mut reached: BTreeMap<String, Vec<Member>> = BTreeMap::new();
            let mut planned = Vec::with_capacity(names.len());
            let mut receipt = Vec::with_capacity(names.len());
            let mut spans = Vec::with_capacity(names.len());
            for (name, address) in &names {
                let read = read_of(address);
                let events = parts
                    .iter()
                    .find(|part| part.address == **address)
                    .map(|part| part.events.clone())
                    .unwrap_or_default();
                let aggregate = self
                    .model
                    .aggregate(&address.name)
                    .ok_or_else(|| HostError::UnknownObject(name.clone()))?;
                // Routed as the participant will route it: for the token, and to check every
                // event before anything is held.
                let commit = aggregate.part(RecordInput {
                    id: &address.key,
                    state: read.state.as_ref(),
                    version: read.version,
                    events: &events,
                    stored_as: &[],
                    meta,
                    now,
                    hlc: stamp,
                    decision: None,
                })?;
                for event in &commit.events {
                    self.encode("event", &event.payload)?;
                }
                token.merge(&Token::of_outbox(&commit.outbox));
                for (key, member) in self.ordered_keys(&commit.outbox) {
                    reached.entry(key).or_default().push(member);
                }
                let count = events.len() as u64;
                let stream =
                    address.stream().ok_or_else(|| HostError::UnknownObject(name.clone()))?;
                if count > 0 {
                    let first = read.version.saturating_add(1);
                    spans.push(Span { stream: stream.clone(), first, last: commit.version });
                }
                receipt.push(Part { stream, version: commit.version, events: count });
                planned.push(crate::decision::PlannedPart {
                    object: name.clone(),
                    version: read.version,
                    hlc: stamp,
                    events,
                });
                stamp = stamp.saturating_add(count);
            }
            let attempts = conn.query(
                "UPDATE gesta_meta SET attempts = attempts + 1 WHERE id = 1 RETURNING attempts",
                &[],
            )?;
            let attempt = attempts
                .first()
                .map(|row| Cols::new(row, "attempts").u64(0))
                .ok_or_else(|| HostError::corrupt("missing meta row"))??;
            // Every ordered view key reached by two or more of the decision's events applies
            // them together.
            let tx = format!("{}#{attempt}", self.name);
            let last = stamp.saturating_sub(1).max(clock);
            let groups = reached
                .into_iter()
                .filter(|(_, members)| members.len() > 1)
                .map(|(key, members)| (key, Group { tx: tx.clone(), members }))
                .collect();
            let tag = DecisionTag { tx: tx.clone(), hlc: last, parts: spans };
            let plan = DecisionPlan {
                tx,
                decision: request.decision.clone(),
                meta: meta.clone(),
                fingerprint: print,
                at: now,
                parts: planned,
                reply,
                token: token.with_hlc(last).encode(),
                receipt,
                groups,
                tag,
            };
            self.ensure(conn, TableGroup::Decisions)?;
            conn.exec(
                "INSERT INTO gesta_decisions (tx, command_id, decision, plan, state, waiting, at)
                 VALUES (?1, ?2, ?3, ?4, 'held', ?5, ?6)",
                &[
                    plan.tx.as_str().into(),
                    command_id.into(),
                    plan.decision.as_str().into(),
                    self.encode("plan", &serde_json::to_value(&plan).map_err(HostError::corrupt)?)?
                        .into(),
                    SqlValue::int(others.len() as u64),
                    SqlValue::int(now),
                ],
            )?;
            self.arm(conn, DECIDE_JOB, now.saturating_add(self.limits.finish_after))?;
            Ok(Applied { value: Hold::Planned(plan), alarm: self.next_alarm(conn)? })
        })
    }

    /// Prepare this instance's part of attempt `prepare.tx` (`/prepare`): if its version is the
    /// one read and it is under its storage budget, keep the intent and hold until the outcome.
    /// A repeat answers `Prepared` again. Arms the `ask` job at [`crate::Limits::hold_timeout`].
    pub fn prepare_decision(
        &self,
        conn: &dyn SqlConn,
        prepare: &Prepare,
        now: Millis,
    ) -> Result<Applied<PrepareAnswer>, HostError> {
        self.guard(|| {
            let kit = self.aggregate_kit()?;
            if prepare.part.object != self.name {
                return Err(HostError::WrongMessage {
                    object: self.name.clone(),
                    message: "another instance's part",
                });
            }
            self.prepare(conn)?;
            if let Some(held) = self.intent_tx(conn)? {
                let answer =
                    if held == prepare.tx { PrepareAnswer::Prepared } else { PrepareAnswer::Held };
                return Ok(Applied::new(answer));
            }
            if self.is_held(conn)? {
                return Ok(Applied::new(PrepareAnswer::Held));
            }
            self.refuse_if_rewriting(conn)?;
            let current = self.load_aggregate(conn, kit)?;
            if current.version != prepare.part.version {
                return Ok(Applied::new(PrepareAnswer::Conflict { version: current.version }));
            }
            self.check_storage(conn)?;
            let part = serde_json::to_value(prepare).map_err(HostError::corrupt)?;
            self.ensure(conn, TableGroup::Decisions)?;
            conn.exec(
                "INSERT INTO gesta_intents (tx, primary_name, version, part, at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                &[
                    prepare.tx.as_str().into(),
                    prepare.primary.as_str().into(),
                    SqlValue::int(current.version),
                    self.encode("intent", &part)?.into(),
                    SqlValue::int(now),
                ],
            )?;
            self.arm(conn, ASK_JOB, now.saturating_add(self.limits.hold_timeout))?;
            Ok(Applied { value: PrepareAnswer::Prepared, alarm: self.next_alarm(conn)? })
        })
    }

    /// The commit point, at the primary: from `held`, record this instance's part through the
    /// ordinary path (events, routes, outbox, the receipt with every part), mark the attempt
    /// committed and send each participant its outcome, in one transaction. A committed
    /// attempt answers its receipt again; an aborted or unknown one, `Aborted`.
    pub fn commit_decision(
        &self,
        conn: &dyn SqlConn,
        tx: &str,
        now: Millis,
    ) -> Result<Applied<Finished>, HostError> {
        self.guard(|| {
            let kit = self.aggregate_kit()?;
            self.prepare(conn)?;
            let plan = match self.attempt(conn, tx)? {
                Some(Kept::Held(plan)) => plan,
                Some(Kept::Committed { command_id }) => {
                    let receipt = self.check_receipt(conn, &command_id, None)?;
                    let receipt = receipt.ok_or_else(|| {
                        HostError::corrupt(format!("decision {tx} committed without a receipt"))
                    })?;
                    return Ok(Applied::new(Finished::Committed(receipt)));
                }
                Some(Kept::Aborted) | None => return Ok(Applied::new(Finished::Aborted)),
            };
            let part =
                plan.parts.first().ok_or_else(|| HostError::corrupt("a plan with no part"))?;
            let current = self.load_aggregate(conn, kit)?;
            if current.version != part.version {
                return Err(HostError::corrupt(format!(
                    "{} moved from version {} while it held {tx}",
                    self.name, part.version
                )));
            }
            let mut commit = kit.part(RecordInput {
                id: &self.address.key,
                state: Some(&current.state),
                version: current.version,
                events: &part.events,
                stored_as: &[],
                meta: &plan.meta,
                now: plan.at,
                hlc: part.hlc,
                decision: Some(&plan.tag),
            })?;
            self.grouped(&mut commit.outbox, &plan.groups);
            let persisting = Persisting {
                command_id: &plan.meta.command_id,
                print: &plan.fingerprint,
                token: Some(&plan.token),
                parts: &plan.receipt,
                part: false,
            };
            // The decision's reply, not the part's.
            let commit = gesta_core::Commit { reply: plan.reply.clone(), ..commit };
            let committed = self.persist(conn, current.version, commit, &persisting, now)?;
            self.tell(conn, &plan, true, now)?;
            Ok(Applied {
                value: Finished::Committed(committed.value),
                alarm: self.next_alarm(conn)?,
            })
        })
    }

    /// Abort attempt `tx`, at the primary, if it is still held: mark it aborted and tell every
    /// participant. An abort never undoes a commit: a committed attempt is left as it is.
    pub fn abort_decision(
        &self,
        conn: &dyn SqlConn,
        tx: &str,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            if let Some(Kept::Held(plan)) = self.attempt(conn, tx)? {
                self.tell(conn, &plan, false, now)?;
            }
            Ok(Applied { value: (), alarm: self.next_alarm(conn)? })
        })
    }

    /// The outcome of attempt `tx`, for a participant that asks (`/outcome`): `Pending` while it
    /// is held, then `Committed` or `Aborted`. An attempt this primary no longer holds answers
    /// `Aborted`: it forgets one only once every participant has its outcome. Never creates
    /// storage.
    pub fn decision_outcome(&self, conn: &dyn SqlConn, tx: &str) -> Result<Verdict, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Verdict::Aborted);
            }
            self.prepare(conn)?;
            let rows = self.query_in(
                conn,
                TableGroup::Decisions,
                "SELECT state FROM gesta_decisions WHERE tx = ?1",
                &[tx.into()],
            )?;
            let Some(row) = rows.first() else { return Ok(Verdict::Aborted) };
            Ok(match Cols::new(row, "decision").str(0)? {
                "held" => Verdict::Pending,
                "committed" => Verdict::Committed,
                _ => Verdict::Aborted,
            })
        })
    }

    /// Which of this object's decision jobs are due, for the platform's alarm: the primary's
    /// `decide` job ([`Object::held_attempt`]) and the participant's `ask` job
    /// ([`Object::plan_ask`]). Never creates storage.
    pub fn decision_jobs(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<Applied<DecisionJobs>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Applied::new(DecisionJobs::default()));
            }
            self.prepare(conn)?;
            let due = |job: &str| -> Result<bool, HostError> {
                let rows = conn.query(
                    "SELECT 1 FROM gesta_jobs WHERE name = ?1 AND due_at <= ?2",
                    &[job.into(), SqlValue::int(now)],
                )?;
                Ok(!rows.is_empty())
            };
            Ok(Applied::new(DecisionJobs { decide: due(DECIDE_JOB)?, ask: due(ASK_JOB)? }))
        })
    }

    /// The primary's `decide` job: the attempt it holds, for the platform to finish (prepare
    /// each participant, then [`Object::commit_decision`] or [`Object::abort_decision`]). Re-arms
    /// the job while one is held; `None` once none is.
    pub fn held_attempt(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<Applied<Option<DecisionPlan>>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Applied::new(None));
            }
            self.prepare(conn)?;
            let rows = self.query_in(
                conn,
                TableGroup::Decisions,
                "SELECT tx FROM gesta_decisions WHERE state = 'held' ORDER BY at, tx LIMIT 1",
                &[],
            )?;
            let held = match rows.first() {
                Some(row) => self.attempt(conn, Cols::new(row, "decision").str(0)?)?,
                None => None,
            };
            match held {
                Some(Kept::Held(plan)) => {
                    self.arm(conn, DECIDE_JOB, now.saturating_add(self.limits.finish_after))?;
                    Ok(Applied { value: Some(*plan), alarm: self.next_alarm(conn)? })
                }
                _ => {
                    conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[DECIDE_JOB.into()])?;
                    Ok(Applied { value: None, alarm: self.next_alarm(conn)? })
                }
            }
        })
    }

    /// The participant's `ask` job: the primary and attempt to ask about, if it still holds an
    /// intent. Re-arms the job, so a lost answer asks again; `None` once no intent is held.
    pub fn plan_ask(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<Applied<Option<(String, String)>>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Applied::new(None));
            }
            self.prepare(conn)?;
            let rows = self.query_in(
                conn,
                TableGroup::Decisions,
                "SELECT tx, primary_name FROM gesta_intents LIMIT 1",
                &[],
            )?;
            match rows.first() {
                Some(row) => {
                    let cols = Cols::new(row, "intent");
                    let ask = (cols.str(1)?.to_string(), cols.str(0)?.to_string());
                    self.arm(conn, ASK_JOB, now.saturating_add(self.limits.hold_timeout))?;
                    Ok(Applied { value: Some(ask), alarm: self.next_alarm(conn)? })
                }
                None => {
                    conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[ASK_JOB.into()])?;
                    Ok(Applied { value: None, alarm: self.next_alarm(conn)? })
                }
            }
        })
    }

    /// What the primary answered about `tx`: applied as its outcome would be. `Pending` leaves
    /// the intent for the next ask.
    pub fn answer_ask(
        &self,
        conn: &dyn SqlConn,
        tx: &str,
        verdict: Verdict,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        let committed = match verdict {
            Verdict::Pending => return Ok(Applied::new(())),
            Verdict::Committed => true,
            Verdict::Aborted => false,
        };
        let applied = self.guard(|| self.decided(conn, tx, committed, now))?;
        Ok(Applied { value: (), alarm: applied.alarm })
    }

    /// The attempts this instance holds or still owes outcomes for, as `(tx, state)`.
    pub fn decisions(&self, conn: &dyn SqlConn) -> Result<Vec<(String, String)>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Vec::new());
            }
            self.prepare(conn)?;
            if !self.has(conn, TableGroup::Decisions)? {
                return Ok(Vec::new());
            }
            let rows = conn.query("SELECT tx, state FROM gesta_decisions ORDER BY tx", &[])?;
            rows.iter()
                .map(|row| {
                    let cols = Cols::new(row, "decision");
                    Ok((cols.str(0)?.to_string(), cols.str(1)?.to_string()))
                })
                .collect()
        })
    }

    /// The attempts this instance holds an intent for (at most one).
    pub fn intents(&self, conn: &dyn SqlConn) -> Result<Vec<String>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Vec::new());
            }
            self.prepare(conn)?;
            if !self.has(conn, TableGroup::Decisions)? {
                return Ok(Vec::new());
            }
            let rows = conn.query("SELECT tx FROM gesta_intents ORDER BY tx", &[])?;
            rows.iter().map(|row| Ok(Cols::new(row, "intent").str(0)?.to_string())).collect()
        })
    }

    // -----------------------------------------------------------------------------------------
    // Internals
    // -----------------------------------------------------------------------------------------

    /// The outcome of `tx`, at a participant ([`Message::Decided`]): record the part it
    /// prepared, or let it go. Holding no intent for `tx`, it does nothing.
    pub(super) fn decided(
        &self,
        conn: &dyn SqlConn,
        tx: &str,
        committed: bool,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        let kit = self.aggregate_kit()?;
        self.prepare(conn)?;
        let rows = self.query_in(
            conn,
            TableGroup::Decisions,
            "SELECT part FROM gesta_intents WHERE tx = ?1",
            &[tx.into()],
        )?;
        let Some(row) = rows.first() else { return Ok(Applied::new(Note::Applied)) };
        let prepare: Prepare = Cols::new(row, "intent").decode(0)?;
        if committed && !prepare.part.events.is_empty() {
            let current = self.load_aggregate(conn, kit)?;
            if current.version != prepare.part.version {
                return Err(HostError::corrupt(format!(
                    "{} moved from version {} while it held {tx}",
                    self.name, prepare.part.version
                )));
            }
            // An ordinary commit once applied: its routes, catch-up cursors and policies are
            // this instance's own.
            let mut commit = kit.part(RecordInput {
                id: &self.address.key,
                state: Some(&current.state),
                version: current.version,
                events: &prepare.part.events,
                stored_as: &[],
                meta: &prepare.meta,
                now: prepare.at,
                hlc: prepare.part.hlc,
                decision: Some(&prepare.tag),
            })?;
            self.grouped(&mut commit.outbox, &prepare.groups);
            let persisting = Persisting {
                command_id: &prepare.meta.command_id,
                print: &prepare.fingerprint,
                token: None,
                parts: &[],
                part: true,
            };
            self.persist(conn, current.version, commit, &persisting, now)?;
        }
        self.change_in(
            conn,
            TableGroup::Decisions,
            "DELETE FROM gesta_intents WHERE tx = ?1",
            &[tx.into()],
        )?;
        conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[ASK_JOB.into()])?;
        Ok(Applied { value: Note::Applied, alarm: self.next_alarm(conn)? })
    }

    /// Settle attempt `tx` as `committed` or aborted, and stage each participant's outcome in
    /// its own lane. The row goes once every outcome is delivered ([`Object::told`]); the
    /// `decide` job, once nothing is held.
    ///
    /// The plan is blanked here, not when an instance is erased. It holds every instance's
    /// events, and one that erases its own cannot tell this primary. Each participant has its part
    /// in its intent.
    fn tell(
        &self,
        conn: &dyn SqlConn,
        plan: &DecisionPlan,
        committed: bool,
        now: Millis,
    ) -> Result<(), HostError> {
        let state = if committed { "committed" } else { "aborted" };
        self.change_in(
            conn,
            TableGroup::Decisions,
            "UPDATE gesta_decisions SET state = ?1, plan = '' WHERE tx = ?2",
            &[state.into(), plan.tx.as_str().into()],
        )?;
        let message = Message::Decided { tx: plan.tx.clone(), committed };
        let body = serde_json::to_string(&message).map_err(HostError::corrupt)?;
        for part in plan.parts.iter().skip(1) {
            conn.exec(
                "INSERT INTO gesta_outbox (target, lane, body, attempts, next_at)
                 VALUES (?1, ?2, ?3, 0, ?4)",
                &[
                    part.object.as_str().into(),
                    format!("{DECIDED_LANE}{}", part.object).into(),
                    body.as_str().into(),
                    SqlValue::int(now),
                ],
            )?;
        }
        if plan.parts.len() <= 1 {
            self.change_in(
                conn,
                TableGroup::Decisions,
                "DELETE FROM gesta_decisions WHERE tx = ?1",
                &[plan.tx.as_str().into()],
            )?;
        } else {
            self.schedule_drain(conn, now)?;
        }
        let held = self.query_in(
            conn,
            TableGroup::Decisions,
            "SELECT 1 FROM gesta_decisions WHERE state = 'held' LIMIT 1",
            &[],
        )?;
        if held.is_empty() {
            conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[DECIDE_JOB.into()])?;
        }
        Ok(())
    }

    /// Blank the plan of each settled attempt that still has one: a build from before
    /// [`Object::tell`] blanked it settled the attempt. The end of a rewrite does, so the instance
    /// keeps none of what it erased.
    pub(super) fn blank_settled(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        self.change_in(
            conn,
            TableGroup::Decisions,
            "UPDATE gesta_decisions SET plan = '' WHERE state != 'held' AND plan != ''",
            &[],
        )?;
        Ok(())
    }

    /// A participant acknowledged its outcome (the drain delivered `body` from a
    /// `decide:` lane): once every one has, the attempt's row goes.
    pub(super) fn told(&self, conn: &dyn SqlConn, body: &str) -> Result<(), HostError> {
        let Ok(Message::Decided { tx, .. }) = serde_json::from_str::<Message>(body) else {
            return Ok(());
        };
        self.change_in(
            conn,
            TableGroup::Decisions,
            "UPDATE gesta_decisions SET waiting = waiting - 1 WHERE tx = ?1 AND waiting > 0",
            &[tx.as_str().into()],
        )?;
        self.change_in(
            conn,
            TableGroup::Decisions,
            "DELETE FROM gesta_decisions WHERE tx = ?1 AND waiting = 0 AND state != 'held'",
            &[tx.into()],
        )?;
        Ok(())
    }

    /// The ordered view keys `outbox` delivers events to, by object name, and the event each
    /// delivery carries.
    fn ordered_keys(&self, outbox: &[Outgoing]) -> Vec<(String, Member)> {
        let mut keys = Vec::new();
        for outgoing in outbox {
            let (Some(target), Message::Event { source, event, .. }) =
                (outgoing.target.object(), &outgoing.message)
            else {
                continue;
            };
            if target.kind == ObjectKind::View
                && self.model.ordered(&format!("view:{}", target.name))
            {
                let member = Member { source: source.clone(), seq: event.seq };
                keys.push((self.model.object_name(target), member));
            }
        }
        keys
    }

    /// Give each delivery in `outbox` to a key in `groups` that key's group.
    fn grouped(&self, outbox: &mut [Outgoing], groups: &BTreeMap<String, Group>) {
        if groups.is_empty() {
            return;
        }
        for Outgoing { target, message } in outbox {
            if let (Some(target), Message::Event { group, .. }) = (target.object(), message)
                && let Some(found) = groups.get(&self.model.object_name(target))
            {
                *group = Some(found.clone());
            }
        }
    }

    /// Whether this instance takes part in an undecided attempt: an intent, or a held row.
    pub(super) fn is_held(&self, conn: &dyn SqlConn) -> Result<bool, HostError> {
        if !self.has(conn, TableGroup::Decisions)? {
            return Ok(false);
        }
        let rows = conn.query(
            "SELECT EXISTS (SELECT 1 FROM gesta_intents)
                 OR EXISTS (SELECT 1 FROM gesta_decisions WHERE state = 'held')",
            &[],
        )?;
        let row = rows.first().ok_or_else(|| HostError::corrupt("held"))?;
        Ok(Cols::new(row, "held").u64(0)? == 1)
    }

    /// Refuse a command while held.
    pub(super) fn refuse_if_held(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        if self.is_held(conn)? {
            return Err(HostError::Held { object: self.name.clone() });
        }
        Ok(())
    }

    fn intent_tx(&self, conn: &dyn SqlConn) -> Result<Option<String>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Decisions,
            "SELECT tx FROM gesta_intents LIMIT 1",
            &[],
        )?;
        rows.first().map(|row| Ok(Cols::new(row, "intent").str(0)?.to_string())).transpose()
    }

    fn attempt(&self, conn: &dyn SqlConn, tx: &str) -> Result<Option<Kept>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Decisions,
            "SELECT state, command_id, plan FROM gesta_decisions WHERE tx = ?1",
            &[tx.into()],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "decision");
        Ok(Some(match cols.str(0)? {
            "held" => Kept::Held(Box::new(cols.decode(2)?)),
            "committed" => Kept::Committed { command_id: cols.str(1)?.to_string() },
            _ => Kept::Aborted,
        }))
    }

    /// Make job `job` due at `at`.
    fn arm(&self, conn: &dyn SqlConn, job: &str, at: Millis) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = excluded.due_at",
            &[job.into(), SqlValue::int(at)],
        )?;
        Ok(())
    }

    /// The front has verified the marks. Check the command against the object's clock and limits.
    pub(super) fn admit(&self, meta: &SendMeta, now: Millis) -> Result<(), HostError> {
        check_command_id(&meta.command_id)?;
        let ahead = hlc::millis(meta.hlc).saturating_sub(now);
        if ahead > self.limits.max_drift {
            return Err(HostError::ClockDrift { ahead, limit: self.limits.max_drift });
        }
        let marks = meta.marks.len();
        if marks > gesta_core::MAX_MARKS {
            return Err(HostError::TooManyMarks { marks, limit: gesta_core::MAX_MARKS });
        }
        Ok(())
    }
}
