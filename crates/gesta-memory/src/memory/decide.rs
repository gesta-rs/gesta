//! Decisions in memory: the shared driver ([`gesta_host::decision::drive`]) over in-process
//! calls, and the jobs that finish what a request left. Every call is one transaction at one
//! object and one step for [`Memory::crash_at`].

use std::{borrow::Cow, cell::RefCell};

use gesta_core::{Json, Millis, SendMeta, StreamId};
pub(super) use gesta_host::driver::decisions::{ASK, DECIDE};
use gesta_host::{
    Applied, Attempt, CommandResponse, DecideRequest, DecisionCalls, DecisionPlan, Finished, Hold,
    HostError, InstanceRead, Note, Object, Prepare, PrepareAnswer, ReadAnswer, SealKeys, Sender,
    SqlConn, Verdict, decision,
    driver::decisions,
    observe::{Declared, Fact, Operation, Outcome},
    projections,
};

use super::{Continuation, Inner, Memory, ints};
use crate::oracle::Causes;
use crate::{JournalEntry, Origin};

/// The explorer already schedules each recovery transaction. Only ordinary requests
/// and alarms count their own crash points.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Request,
    Alarm,
    Explorer,
}

impl Mode {
    fn step<T>(
        self,
        inner: &mut Inner,
        name: &str,
        run: impl FnOnce(&mut Inner) -> Result<T, HostError>,
    ) -> Result<Option<T>, HostError> {
        if self == Self::Explorer { run(inner).map(Some) } else { inner.step(name, run) }
    }
}

/// A request's calls, in process. A crash at a participant is an object that did not answer;
/// a crash at the primary ends the request, as an isolate's death ends what it was serving.
struct Calls<'a> {
    inner: RefCell<&'a mut Inner>,
    primary: &'a str,
    command_id: &'a str,
    mode: Mode,
    /// A client's keys; `None` for the model's own decision (a policy's or saga's).
    keys: Option<SealKeys>,
    /// What the request followed, for the oracle: the attempt's events are caused by it.
    causes: Causes,
}

impl<'a> Calls<'a> {
    fn new(
        inner: &'a mut Inner,
        primary: &'a str,
        request: &'a DecideRequest,
        keys: Option<SealKeys>,
        causes: Causes,
    ) -> Self {
        Self {
            inner: RefCell::new(inner),
            primary,
            command_id: &request.meta.command_id,
            mode: Mode::Request,
            keys,
            causes,
        }
    }

    fn ended(&self) -> HostError {
        HostError::Pending { command_id: self.command_id.into() }
    }
}

fn unreachable(object: &str) -> HostError {
    HostError::Unreachable { object: object.to_string(), error: "its isolate died".into() }
}

impl DecisionCalls for Calls<'_> {
    fn attempts(&self, count: u32) {
        self.inner.borrow().record(|_| Fact::Attempts { recovery: false, count });
    }

    fn prepare_conflict(&self) {
        self.inner.borrow().record(|_| Fact::PrepareConflict);
    }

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
        let name = self.primary;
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
        let answer = self.mode.step(&mut inner, object, |inner| {
            inner.slot(object)?.tx(|db, o| o.prepare_decision(db, prepare, now))
        })?;
        answer.ok_or_else(|| unreachable(object))
    }

    async fn commit(&self, tx: &str) -> Result<Finished, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = self.primary;
        let now = inner.clock(name);
        let causes = inner.decision_causes.get(tx).cloned().unwrap_or_default();
        let answer = inner.recording(name, tx, |inner| {
            self.mode.step(inner, name, |inner| {
                inner.traced(name, &causes, |inner| {
                    inner.slot(name)?.tx(|db, o| o.commit_decision(db, tx, now))
                })
            })
        })?;
        answer.ok_or_else(|| self.ended())
    }

    async fn abort(&self, tx: &str) -> Result<(), HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = self.primary;
        let now = if self.mode == Mode::Alarm { inner.now } else { inner.clock(name) };
        let answer = self.mode.step(&mut inner, name, |inner| {
            inner.slot(name)?.tx(|db, o| o.abort_decision(db, tx, now))
        })?;
        answer.ok_or_else(|| self.ended())
    }

    async fn pause(&self, _attempt: u32) {}
}

struct Recovery<'a> {
    inner: &'a mut Inner,
    name: &'a str,
    mode: Mode,
}

impl decisions::Recovery for Recovery<'_> {
    // A local crash stops this alarm without returning a storage error.
    type Error = Option<HostError>;

    fn resumed(&mut self) {
        self.inner.record(|_| Fact::Attempts { recovery: true, count: 1 });
    }

    fn plan<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn SqlConn, &Object, Millis) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, Self::Error> {
        let name = self.name;
        let now = self.inner.now;
        self.mode
            .step(self.inner, name, |inner| inner.slot(name)?.tx(|db, o| work(db, o, now)))?
            .ok_or(None)
    }

    fn calls<'a>(&'a mut self, plan: &'a DecisionPlan) -> impl DecisionCalls + 'a {
        Calls {
            inner: RefCell::new(self.inner),
            primary: self.name,
            command_id: &plan.meta.command_id,
            mode: self.mode,
            keys: None,
            causes: Causes::new(),
        }
    }

    fn failed(&mut self, _: &str, error: HostError, aborted: bool) -> Result<(), Self::Error> {
        match error {
            HostError::Pending { .. } => Err(None),
            _ if aborted && self.mode == Mode::Explorer => Ok(()),
            error => Err(Some(error)),
        }
    }

    async fn verdict(&mut self, primary: &str, tx: &str) -> Result<Option<Verdict>, Self::Error> {
        let verdict = self.mode.step(self.inner, primary, |inner| {
            inner.slot(primary)?.tx(|db, o| o.decision_outcome(db, tx).map(Applied::new))
        });
        match verdict {
            Err(_) if self.mode == Mode::Explorer => Ok(None),
            result => Ok(result?),
        }
    }

    fn answer(&mut self, tx: String, verdict: Verdict) -> Result<(), Self::Error> {
        let name = self.name;
        let now = self.inner.now;
        let causes = self.inner.decision_causes.get(&tx).cloned().unwrap_or_default();
        self.inner
            .recording(name, &tx, |inner| {
                self.mode.step(inner, name, |inner| {
                    inner.traced(name, &causes, |inner| {
                        inner.slot(name)?.tx(|db, o| o.answer_ask(db, &tx, verdict, now))
                    })
                })
            })?
            .ok_or(None)
    }
}

impl Inner {
    /// One boundary chosen by the explorer. Crashes here are separate scheduling choices.
    pub(super) fn decision_step(
        &mut self,
        name: &str,
        job: &str,
        next: Option<Continuation>,
    ) -> Result<Option<Continuation>, HostError> {
        let mut recovery = Recovery { inner: self, name, mode: Mode::Explorer };
        match projections::ready(decisions::step(&mut recovery, job, next)) {
            Some(Ok(next)) => Ok(next),
            Some(Err(Some(error))) => Err(error),
            _ => Ok(None),
        }
    }

    /// The version of aggregate `name`, read without creating its storage: 0 before its first
    /// commit.
    fn version_of(&self, name: &str) -> u64 {
        let Some(slot) = self.objects.get(name) else { return 0 };
        let version = ints(&slot.db, "SELECT version FROM gesta_meta", &[]);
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

    /// `false` if a local crash ended the alarm. Checking which jobs are due does
    /// not consume a crash point.
    pub(super) fn run_decisions(&mut self, name: &str) -> Result<bool, HostError> {
        let now = self.now;
        let due = self.slot(name)?.tx(|db, o| o.decision_jobs(db, now))?;
        if !due.decide && !due.ask {
            return Ok(true);
        }
        let mut recovery = Recovery { inner: self, name, mode: Mode::Alarm };
        let result = match projections::ready(decisions::run(&mut recovery, due)) {
            Some(Ok(())) => Ok(true),
            Some(Err(Some(error))) => Err(error),
            _ => Ok(false),
        };
        self.record(|_| Fact::Progress {
            job: gesta_host::driver::Job::Decisions,
            elapsed: std::time::Duration::from_millis(self.now.saturating_sub(now)),
            outcome: match &result {
                Ok(true) => Outcome::Succeeded,
                Ok(false) => Outcome::Cancelled,
                Err(error) => Outcome::error(error),
            },
            items: None,
        });
        result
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
        calls.attempts(1);
        drop(calls);
        match held? {
            Attempt::Answered(response) => Ok(response),
            Attempt::Again => Err(again),
            Attempt::Planned(plan) => {
                let slot = self.slot(primary)?;
                if slot.next.is_none() {
                    slot.next = Some(decisions::held(plan));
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
            self.decide_hold(&request, name, &participants, None, causes.clone(), again)
        } else {
            let calls = Calls::new(self, name, &request, None, causes.clone());
            let driven = decision::drive(&model, &limits, &request, &calls);
            projections::ready(driven).unwrap_or_else(|| Err(calls.ended()))
        };
        decision::note(&model, &request, response)
    }
}

impl Memory {
    pub(crate) fn admit_decision<'a>(
        &self,
        request: &'a DecideRequest,
    ) -> Result<Cow<'a, DecideRequest>, HostError> {
        let inner = self.inner.borrow();
        inner.token_keys.decision(inner.model.name(), request)
    }

    /// Decide `request` against every instance it involves, every step at once: the reads, the
    /// primary's hold, each participant's prepare and the commit. Outcomes reach the
    /// participants through their lanes, as [`Memory::settle`] delivers them.
    ///
    /// A crash ([`Memory::crash_at`]) at the primary ends the request with
    /// [`HostError::Pending`]: its `decide` job finishes the attempt, and a resend answers the
    /// receipt.
    pub fn decide(&self, request: &DecideRequest) -> Result<CommandResponse, HostError> {
        self.observed(
            Operation::Decision,
            |model| Declared::decision(model, &request.decision),
            || self.decide_admitted(self.admit_decision(request)?.as_ref(), false),
            Outcome::command,
        )
    }

    /// The explorer stops after the hold. The primary finishes the attempt in scheduled steps.
    pub(crate) fn decide_admitted(
        &self,
        request: &DecideRequest,
        hold_only: bool,
    ) -> Result<CommandResponse, HostError> {
        let mut inner = self.inner.borrow_mut();
        let model = inner.model.clone();
        let limits = inner.limits;
        let names = decision::involved(&model, &limits, request)?;
        let primary = names.first().map_or("", String::as_str);
        let address = model
            .parse_object_name(primary)
            .ok_or_else(|| HostError::UnknownObject(primary.into()))?;
        let keys = inner.fetch_keys(&address, &request.payload)?;
        let response = if hold_only {
            let participants = names.get(1..).unwrap_or_default();
            let again =
                HostError::Contended { command_id: request.meta.command_id.clone(), attempts: 1 };
            inner.decide_hold(request, primary, participants, Some(keys), Causes::new(), again)?
        } else {
            let calls = Calls::new(&mut inner, primary, request, Some(keys), Causes::new());
            let driven = decision::drive(&model, &limits, request, &calls);
            projections::ready(driven).unwrap_or_else(|| Err(calls.ended()))?
        };
        inner.token_keys.sign_response(model.name(), response)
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
