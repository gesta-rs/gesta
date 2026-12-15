//! Decisions in memory: the shared driver ([`crucible_host::decision::drive`]) over in-process
//! calls, and the jobs that finish what a request left. Every call is one transaction at one
//! object and one step for [`Memory::crash_at`].

use std::cell::RefCell;

use crucible_core::{Json, SendMeta, StreamId};
use crucible_host::{
    Applied, Attempt, CommandResponse, DecideRequest, DecisionCalls, Finished, Hold, HostError,
    InstanceRead, Note, Prepare, PrepareAnswer, ReadAnswer, SealKeys, Sender, decision,
    projections,
};

use super::{Continuation, Inner, Memory, ints};
use crate::oracle::Causes;
use crate::{JournalEntry, Origin};

/// The primary's job and the participant's, as the host names them.
pub(super) const DECIDE: &str = "decide";
pub(super) const ASK: &str = "ask";

/// A request's calls, in process. A crash at a participant is an object that did not answer;
/// a crash at the primary ends the request, as an isolate's death ends what it was serving.
struct Calls<'a> {
    inner: RefCell<&'a mut Inner>,
    primary: String,
    command_id: String,
    /// A client's keys; `None` for the model's own decision (a policy's or saga's).
    keys: Option<SealKeys>,
    /// What the request followed, for the oracle: the attempt's events are caused by it.
    causes: Causes,
}

impl<'a> Calls<'a> {
    fn new(
        inner: &'a mut Inner,
        primary: &str,
        request: &DecideRequest,
        keys: Option<SealKeys>,
        causes: Causes,
    ) -> Self {
        let command_id = request.meta.command_id.clone();
        Self { inner: RefCell::new(inner), primary: primary.to_string(), command_id, keys, causes }
    }

    fn ended(&self) -> HostError {
        HostError::Pending { command_id: self.command_id.clone() }
    }
}

fn unreachable(object: &str) -> HostError {
    HostError::Unreachable { object: object.to_string(), error: "its isolate died".into() }
}

impl DecisionCalls for Calls<'_> {
    async fn read(&self, object: &str) -> Result<ReadAnswer, HostError> {
        let mut inner = self.inner.borrow_mut();
        let now = inner.clock(object);
        let answer =
            inner.step(object, |inner| inner.slot(object)?.tx(|db, o| o.decision_read(db, now)))?;
        answer.ok_or_else(|| unreachable(object))
    }

    async fn hold(
        &self,
        request: &DecideRequest,
        reads: Option<&[InstanceRead]>,
    ) -> Result<Hold, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = self.primary.as_str();
        let now = inner.clock(name);
        let from = match &self.keys {
            Some(keys) => Sender::Client(keys),
            None => Sender::Model,
        };
        let answer = inner.step(name, |inner| {
            inner.slot(name)?.tx(|db, o| o.hold_decision(db, request, reads, from, now))
        })?;
        if let Some(Hold::Planned(plan)) = &answer {
            inner.decision_causes.insert(plan.tx.clone(), self.causes.clone());
        }
        answer.ok_or_else(|| self.ended())
    }

    async fn prepare(&self, prepare: &Prepare) -> Result<PrepareAnswer, HostError> {
        let mut inner = self.inner.borrow_mut();
        let object = prepare.part.object.as_str();
        let now = inner.clock(object);
        let answer = inner.step(object, |inner| {
            inner.slot(object)?.tx(|db, o| o.prepare_decision(db, prepare, now))
        })?;
        answer.ok_or_else(|| unreachable(object))
    }

    async fn commit(&self, tx: &str) -> Result<Finished, HostError> {
        let mut inner = self.inner.borrow_mut();
        let answer = inner.commit_step(&self.primary, tx)?;
        answer.ok_or_else(|| self.ended())
    }

    async fn abort(&self, tx: &str) -> Result<(), HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = self.primary.as_str();
        let now = inner.clock(name);
        let answer = inner
            .step(name, |inner| inner.slot(name)?.tx(|db, o| o.abort_decision(db, tx, now)))?;
        answer.ok_or_else(|| self.ended())
    }

    async fn pause(&self, _attempt: u32) {}
}

impl Inner {
    /// One step of `name`'s `decide` or `ask` job, for the explorer: its continuation `next`,
    /// else the job's first step. Each step is one transaction or call; the continuation lives
    /// in the isolate, so a crash loses it and the job, re-armed in storage, starts again.
    pub(super) fn decision_step(
        &mut self,
        name: &str,
        job: &str,
        next: Option<Continuation>,
    ) -> Result<Option<Continuation>, HostError> {
        let now = self.now;
        Ok(match next {
            None if job == DECIDE => {
                let held = self.slot(name)?.tx(|db, o| o.held_attempt(db, now))?;
                held.map(|plan| {
                    let prepared = plan.parts.len() <= 1;
                    if prepared {
                        Continuation::DecideFinish(plan, true)
                    } else {
                        Continuation::DecidePrepare(plan, 0)
                    }
                })
            }
            None => {
                let ask = self.slot(name)?.tx(|db, o| o.plan_ask(db, now))?;
                ask.map(|(primary, tx)| Continuation::AskPrimary { primary, tx })
            }
            Some(Continuation::DecidePrepare(plan, index)) => {
                let Some(prepare) = plan.prepares().nth(index) else {
                    return Ok(Some(Continuation::DecideFinish(plan, true)));
                };
                let object = prepare.part.object.clone();
                let clock = self.clock(&object);
                let answer =
                    self.slot(&object)?.tx(|db, o| o.prepare_decision(db, &prepare, clock));
                match answer {
                    Ok(PrepareAnswer::Prepared) if index + 1 < plan.parts.len() - 1 => {
                        Some(Continuation::DecidePrepare(plan, index + 1))
                    }
                    Ok(PrepareAnswer::Prepared) => Some(Continuation::DecideFinish(plan, true)),
                    _ => Some(Continuation::DecideFinish(plan, false)),
                }
            }
            Some(Continuation::DecideFinish(plan, true)) => {
                let clock = self.clock(name);
                let causes = self.decision_causes.get(&plan.tx).cloned().unwrap_or_default();
                let committed = self.recording(name, &plan.tx, |inner| {
                    inner.traced(name, &causes, |inner| {
                        inner.slot(name)?.tx(|db, o| o.commit_decision(db, &plan.tx, clock))
                    })
                });
                // Refused at the commit point: nothing is committed, so the attempt aborts.
                if committed.is_err() {
                    self.slot(name)?.tx(|db, o| o.abort_decision(db, &plan.tx, clock))?;
                }
                None
            }
            Some(Continuation::DecideFinish(plan, false)) => {
                let clock = self.clock(name);
                self.slot(name)?.tx(|db, o| o.abort_decision(db, &plan.tx, clock))?;
                None
            }
            Some(Continuation::AskPrimary { primary, tx }) => {
                let verdict = self.slot(&primary).and_then(|slot| {
                    slot.tx(|db, o| o.decision_outcome(db, &tx).map(Applied::new))
                });
                // A primary that did not answer is asked again at the next ask.
                verdict.ok().map(|verdict| Continuation::AskAnswer { tx, verdict })
            }
            Some(Continuation::AskAnswer { tx, verdict }) => {
                let causes = self.decision_causes.get(&tx).cloned().unwrap_or_default();
                self.recording(name, &tx, |inner| {
                    inner.traced(name, &causes, |inner| {
                        inner.slot(name)?.tx(|db, o| o.answer_ask(db, &tx, verdict, now))
                    })
                })?;
                None
            }
            Some(other) => Some(other),
        })
    }

    /// The commit point at `primary`: one step, traced for the causality oracle.
    fn commit_step(&mut self, primary: &str, tx: &str) -> Result<Option<Finished>, HostError> {
        let now = self.clock(primary);
        let causes = self.decision_causes.get(tx).cloned().unwrap_or_default();
        self.recording(primary, tx, |inner| {
            inner.step(primary, |inner| {
                inner.traced(primary, &causes, |inner| {
                    inner.slot(primary)?.tx(|db, o| o.commit_decision(db, tx, now))
                })
            })
        })
    }

    /// The version of aggregate `name`, read without creating its storage: 0 before its first
    /// commit.
    fn version_of(&self, name: &str) -> u64 {
        let Some(slot) = self.objects.get(name) else { return 0 };
        let version = ints(&slot.db, "SELECT version FROM crucible_meta", &[]);
        version.first().and_then(|version| u64::try_from(*version).ok()).unwrap_or(0)
    }

    /// Run `f`, which may record a part of decision `tx` at aggregate `name`, and journal the
    /// events it recorded ([`Origin::Decision`]): whatever `f` answers, since a crash after a
    /// transaction took effect answers nothing.
    pub(super) fn recording<T>(
        &mut self,
        name: &str,
        tx: &str,
        f: impl FnOnce(&mut Self) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        let before = self.version_of(name);
        let result = f(self);
        let after = self.version_of(name);
        if after > before {
            let slot = self.slot(name)?;
            let address = slot.object.address().clone();
            let limit = usize::try_from(after - before).unwrap_or(usize::MAX);
            let events =
                slot.tx(|db, object| object.events(db, before, limit).map(Applied::new))?;
            self.journal.push(JournalEntry::Committed {
                stream: StreamId::new(&address.name, &address.key),
                events,
                origin: Origin::Decision { tx: tx.to_string() },
            });
        }
        result
    }

    /// Whether `name`'s job `job` is due.
    fn job_due(&mut self, name: &str, job: &str) -> Result<bool, HostError> {
        let now = self.now;
        let slot = self.slot(name)?;
        let due = ints(
            &slot.db,
            "SELECT 1 FROM crucible_jobs WHERE name = ?1 AND due_at <= ?2",
            &[job.into(), crucible_host::SqlValue::int(now)],
        );
        Ok(!due.is_empty())
    }

    /// The primary's `decide` job, if due: prepare each participant of the attempt it holds,
    /// each a step, then commit, or abort if one did not prepare. `false` if a crash ended the
    /// alarm.
    pub(super) fn run_decide(&mut self, name: &str) -> Result<bool, HostError> {
        if !self.job_due(name, DECIDE)? {
            return Ok(true);
        }
        let now = self.now;
        let held =
            self.step(name, |inner| inner.slot(name)?.tx(|db, o| o.held_attempt(db, now)))?;
        let Some(held) = held else { return Ok(false) };
        let Some(plan) = held else { return Ok(true) };
        for prepare in plan.prepares() {
            let object = prepare.part.object.clone();
            let clock = self.clock(&object);
            let answer = self.step(&object, |inner| {
                Ok(inner.slot(&object)?.tx(|db, o| o.prepare_decision(db, &prepare, clock)))
            })?;
            if !matches!(answer, Some(Ok(PrepareAnswer::Prepared))) {
                let aborted = self.step(name, |inner| {
                    inner.slot(name)?.tx(|db, o| o.abort_decision(db, &plan.tx, now))
                })?;
                return Ok(aborted.is_some());
            }
        }
        Ok(self.commit_step(name, &plan.tx)?.is_some())
    }

    /// The participant's `ask` job, if due: ask the primary about the intent it holds, and
    /// apply the answer. `false` if a crash ended the alarm.
    pub(super) fn run_ask(&mut self, name: &str) -> Result<bool, HostError> {
        if !self.job_due(name, ASK)? {
            return Ok(true);
        }
        let now = self.now;
        let ask = self.step(name, |inner| inner.slot(name)?.tx(|db, o| o.plan_ask(db, now)))?;
        let Some(ask) = ask else { return Ok(false) };
        let Some((primary, tx)) = ask else { return Ok(true) };
        let verdict = self.step(&primary, |inner| {
            inner.slot(&primary)?.tx(|db, o| o.decision_outcome(db, &tx).map(Applied::new))
        })?;
        // A primary that did not answer is asked again at the next ask.
        let Some(verdict) = verdict else { return Ok(true) };
        let causes = self.decision_causes.get(&tx).cloned().unwrap_or_default();
        let answered = self.recording(name, &tx, |inner| {
            inner.step(name, |inner| {
                inner.traced(name, &causes, |inner| {
                    inner.slot(name)?.tx(|db, o| o.answer_ask(db, &tx, verdict, now))
                })
            })
        })?;
        Ok(answered.is_some())
    }
}

impl Inner {
    /// Read every participant, then decide and hold at `primary`, for the explorer. A planned
    /// attempt is left in the primary's isolate as the `decide` job's continuation (unless that
    /// isolate is busy with another), and the request answers [`HostError::Pending`], as one
    /// that ended at a step boundary does; a held or moved instance answers `again`.
    fn decide_hold(
        &mut self,
        request: &DecideRequest,
        primary: &str,
        participants: &[String],
        keys: Option<SealKeys>,
        causes: Causes,
        again: HostError,
    ) -> Result<CommandResponse, HostError> {
        let calls = Calls::new(self, primary, request, keys, causes);
        let held = decision::hold(request, participants, &calls);
        let ended = calls.ended();
        let held = projections::ready(held).unwrap_or_else(|| Err(ended.clone()));
        drop(calls);
        match held? {
            Attempt::Answered(response) => Ok(response),
            Attempt::Again => Err(again),
            Attempt::Planned(plan) => {
                let slot = self.slot(primary)?;
                if slot.next.is_none() {
                    slot.next = Some(if plan.parts.len() <= 1 {
                        Continuation::DecideFinish(plan, true)
                    } else {
                        Continuation::DecidePrepare(plan, 0)
                    });
                }
                Err(ended)
            }
        }
    }

    /// A policy's or saga's decision, delivered to `name`, its primary: decided as a client's
    /// is, all at once. For the explorer, the delivery reads and holds, the primary's `decide`
    /// job finishes the attempt in steps of its own, and the delivery is answered
    /// [`HostError::Pending`] (or [`HostError::Held`]), which defers its lane without counting
    /// an attempt; the retry finds the receipt.
    pub(super) fn deliver_decide(
        &mut self,
        name: &str,
        decision: &str,
        payload: &Json,
        meta: &SendMeta,
        causes: &Causes,
    ) -> Result<Note, HostError> {
        let model = self.model.clone();
        let limits = self.limits;
        let request = DecideRequest {
            decision: decision.into(),
            payload: payload.clone(),
            meta: meta.clone(),
        };
        let participants = decision::participants_at(&model, &limits, &request, name)?;
        let response = if self.stepwise {
            let again = HostError::Held { object: name.into() };
            self.decide_hold(&request, name, &participants, None, causes.clone(), again)?
        } else {
            let calls = Calls::new(self, name, &request, None, causes.clone());
            let driven = decision::drive(&model, &limits, &request, &calls);
            projections::ready(driven).unwrap_or_else(|| Err(calls.ended()))?
        };
        decision::note(&model, &request, response)
    }
}

impl Memory {
    /// The client's half of a decision, for the explorer: read every participant, then decide
    /// and hold at the primary ([`Inner::decide_hold`]); a held or moved instance answers
    /// [`HostError::Contended`] after one attempt.
    pub(crate) fn decide_hold(
        &self,
        request: &DecideRequest,
    ) -> Result<CommandResponse, HostError> {
        let (model, limits) = {
            let inner = self.inner.borrow();
            (inner.model.clone(), inner.limits)
        };
        let names = decision::involved(&model, &limits, request)?;
        let primary = names.first().cloned().unwrap_or_default();
        let address = model
            .parse_object_name(&primary)
            .ok_or_else(|| HostError::UnknownObject(primary.clone()))?;
        let keys = self.fetch_keys(&address, &request.payload)?;
        let participants = names.get(1..).unwrap_or_default();
        let again =
            HostError::Contended { command_id: request.meta.command_id.clone(), attempts: 1 };
        let mut inner = self.inner.borrow_mut();
        inner.decide_hold(request, &primary, participants, Some(keys), Causes::new(), again)
    }

    /// Decide `request` against every instance it involves, every step at once: the reads, the
    /// primary's hold, each participant's prepare and the commit. Outcomes reach the
    /// participants through their lanes, as [`Memory::settle`] delivers them.
    ///
    /// A crash ([`Memory::crash_at`]) at the primary ends the request with
    /// [`HostError::Pending`]: its `decide` job finishes the attempt, and a resend answers the
    /// receipt.
    pub fn decide(&self, request: &DecideRequest) -> Result<CommandResponse, HostError> {
        let (model, limits) = {
            let inner = self.inner.borrow();
            (inner.model.clone(), inner.limits)
        };
        let names = decision::involved(&model, &limits, request)?;
        let primary = names.first().cloned().unwrap_or_default();
        let address = model
            .parse_object_name(&primary)
            .ok_or_else(|| HostError::UnknownObject(primary.clone()))?;
        let keys = self.fetch_keys(&address, &request.payload)?;
        let mut inner = self.inner.borrow_mut();
        let calls = Calls::new(&mut inner, &primary, request, Some(keys), Causes::new());
        let driven = decision::drive(&model, &limits, request, &calls);
        projections::ready(driven).unwrap_or_else(|| Err(calls.ended()))
    }

    /// Every attempt a primary holds or still owes outcomes for, as `(object, tx, state)`.
    pub fn decisions(&self) -> Result<Vec<(String, String, String)>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let names: Vec<String> = inner.objects.keys().cloned().collect();
        let mut all = Vec::new();
        for name in names {
            let rows = inner.slot(&name)?.tx(|db, o| o.decisions(db).map(Applied::new))?;
            all.extend(rows.into_iter().map(|(tx, state)| (name.clone(), tx, state)));
        }
        Ok(all)
    }

    /// Every intent a participant holds, as `(object, tx)`.
    pub fn intents(&self) -> Result<Vec<(String, String)>, HostError> {
        let mut inner = self.inner.borrow_mut();
        let names: Vec<String> = inner.objects.keys().cloned().collect();
        let mut all = Vec::new();
        for name in names {
            let rows = inner.slot(&name)?.tx(|db, o| o.intents(db).map(Applied::new))?;
            all.extend(rows.into_iter().map(|tx| (name.clone(), tx)));
        }
        Ok(all)
    }
}
