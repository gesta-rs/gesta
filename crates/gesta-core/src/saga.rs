//! Sagas: a process at a key that an event starts, that sends commands and hears each one's
//! reply or rejection once, sets timers, and finishes.
//!
//! A saga is a stateful policy. Like a policy, it reads events of the aggregates it declares, at
//! the keys [`SagaOf::keys`] gives, and acts on new events only (sagas are never backfilled).
//! Unlike a policy, it keeps a typed state, and the outcome of every command it sends comes back
//! to it as a step of its own ([`SagaSends`]), as do its timers ([`Saga::on_timeout`]).
//!
//! Every handler is pure and synchronous, as `decide` is, and must not panic. A saga keeps no
//! event log, so it never refolds: its state must stay decodable as its type changes (give new
//! fields serde defaults).

use std::{
    collections::{BTreeMap, BTreeSet},
    marker::PhantomData,
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{
    Address, Aggregate, Command, Decision, Envelope, Handles, Json, Keys, KitError, Millis,
    ObjectKind, Rewrite, RewriteDone, RewriteFailure, StreamId, When,
    decision::PendingDecide,
    domain::{PendingRewrite, PendingSend, check_timer_key},
    json::reserved_id,
    kit::{
        ConsumerKit, Mark, Message, Outcome, Outgoing, Reaction, SendMeta, StoredEvent, Timer,
        TimerOp,
    },
    model::KeysFn,
};

const DAY: Millis = 24 * 60 * 60 * 1_000;

/// A saga type: its name and state, and what it does when one of its timers fires.
pub trait Saga: 'static {
    const NAME: &'static str;
    /// What the saga keeps between steps. Read back on every step, so it must stay decodable.
    type State: Serialize + DeserializeOwned + 'static;

    /// Timer `key`, set with [`Steps::schedule`], fired.
    fn on_timeout(state: &mut Self::State, key: &str, steps: &mut Steps) {
        let _ = (state, key, steps);
    }

    /// How long a finished saga stays readable before its object is emptied. The host keeps it
    /// at least one retry window and an hour, so no redelivery can arrive after it. Seven days by
    /// default.
    fn retention() -> Millis {
        7 * DAY
    }
}

/// How a saga reads events of aggregate `A`.
pub trait SagaOf<A: Aggregate>: Saga {
    /// Which saga key an event goes to, as a policy's keys.
    fn keys(event: &Envelope<A::Event>) -> Keys;

    /// An event for a key with no saga yet: start one by returning its state, or ignore the event
    /// with `None`.
    fn start(event: &Envelope<A::Event>, steps: &mut Steps) -> Option<Self::State>;

    /// An event for a running saga. Ignored unless implemented.
    fn on(state: &mut Self::State, event: &Envelope<A::Event>, steps: &mut Steps) {
        let _ = (state, event, steps);
    }
}

/// What a saga does with the outcome of command `C`, which it sends with [`Steps::send`]. Each
/// command it sends is answered once, by exactly one of the two, in the order the saga hears
/// them. A command that is dead-lettered is answered by neither: a timer covers that case.
pub trait SagaSends<C: Command>: Saga {
    fn on_reply(state: &mut Self::State, command: &C, reply: &C::Reply, steps: &mut Steps);

    fn on_rejection(
        state: &mut Self::State,
        command: &C,
        rejection: &C::Rejection,
        steps: &mut Steps,
    );
}

/// What a saga does with the outcome of rewrite `R`, which it sends with [`Steps::rewrite`] to
/// instance `id` of `R::Of` with `input`. Each is answered once, finished: by exactly one of the
/// two, in the order the saga hears them. A rewrite still running is not an outcome.
pub trait SagaRewrites<R: Rewrite>: Saga {
    fn on_rewritten(
        state: &mut Self::State,
        id: &str,
        input: &R::Input,
        done: &RewriteDone,
        steps: &mut Steps,
    );

    fn on_rewrite_failed(
        state: &mut Self::State,
        id: &str,
        input: &R::Input,
        failure: &RewriteFailure,
        steps: &mut Steps,
    );
}

/// What a saga does with the outcome of a delete of aggregate `A`'s instance `id`, which it sends
/// with [`Steps::delete`]. Each is answered once, finished, by exactly one of the two.
pub trait SagaDeletes<A: Aggregate>: Saga {
    fn on_deleted(state: &mut Self::State, id: &str, done: &RewriteDone, steps: &mut Steps);

    /// The delete stopped: a projection's rewrite handler panicked, or a rollback removed a
    /// consumer it had to tell. The instance keeps its events and state. Another
    /// [`Steps::delete`] is a new delete. Send it from a timer, and give up after some: one that
    /// a handler's bug stops fails again at once.
    fn on_delete_failed(
        state: &mut Self::State,
        id: &str,
        failure: &RewriteFailure,
        steps: &mut Steps,
    );
}

/// What a saga's step wants done: commands to send, timers to set or cancel, and whether the saga
/// is finished. Staged in the same transaction as the step's new state.
#[derive(Debug, Default)]
pub struct Steps {
    sends: Vec<PendingSend>,
    decides: Vec<PendingDecide>,
    rewrites: Vec<PendingRewrite>,
    timers: Vec<StepTimer>,
    forgets: Vec<String>,
    finished: bool,
    error: Option<KitError>,
}

#[derive(Debug)]
enum StepTimer {
    Schedule(String, When),
    Cancel(String),
}

impl Steps {
    /// Send `command` to aggregate `A` instance `id` (declare it with [`SagaBuilder::sends`]).
    /// Its id is numbered from the saga's key, so a step that runs again sends the same command,
    /// and the target dedupes it. Its outcome comes back through [`SagaSends`].
    pub fn send<A, C>(&mut self, id: impl Into<String>, command: C)
    where
        A: Handles<C>,
        C: Command,
    {
        match serde_json::to_value(&command) {
            Ok(payload) => self.sends.push(PendingSend {
                aggregate: A::NAME,
                id: id.into(),
                command: C::NAME,
                payload,
            }),
            Err(error) => {
                self.error.get_or_insert(KitError::encode(C::NAME, error));
            }
        }
    }

    /// Send decision `D` with `command` ([`crate::Decision`]; declare it with
    /// [`SagaBuilder::decides`]) to its primary, the instance its command involves whose object
    /// name sorts first. Its id is numbered as a send's is, and its outcome comes back through
    /// [`SagaSends`] for its command. A command that involves no instance fails the step.
    pub fn decide<D: Decision>(&mut self, command: D::Command) {
        match PendingDecide::new::<D>(&command) {
            Ok(decide) => self.decides.push(decide),
            Err(error) => {
                self.error.get_or_insert(error);
            }
        }
    }

    /// Rewrite `R::Of`'s instance `id` with `input` ([`crate::Rewrite`]; declare it with
    /// [`SagaBuilder::rewrites`]). Its id is numbered as a send's is. It waits in the instance's
    /// lane while the rewrite runs, and its outcome comes back through [`SagaRewrites`] once it
    /// is done or failed.
    pub fn rewrite<R: Rewrite>(&mut self, id: impl Into<String>, input: &R::Input) {
        match PendingRewrite::new::<R>(id, input) {
            Ok(rewrite) => self.rewrites.push(rewrite),
            Err(error) => {
                self.error.get_or_insert(error);
            }
        }
    }

    /// Delete aggregate `A`'s instance `id` ([`crate::DELETE_REWRITE`]; declare it with
    /// [`SagaBuilder::deletes`]), heard through [`SagaDeletes`] once it is done or has failed.
    pub fn delete<A: Aggregate>(&mut self, id: impl Into<String>) {
        self.rewrites.push(PendingRewrite::delete::<A>(id));
    }

    /// Fire [`Saga::on_timeout`] with `key` at `when`, unless it is cancelled first. Scheduling a
    /// key that has a pending timer replaces it. Keys are 1 to [`crate::MAX_TIMER_KEY_LEN`] bytes.
    pub fn schedule(&mut self, key: impl Into<String>, when: When) {
        let key = key.into();
        match check_timer_key(&key) {
            Ok(()) => self.timers.push(StepTimer::Schedule(key, when)),
            Err(error) => {
                self.error.get_or_insert(error);
            }
        }
    }

    /// Cancel timer `key`, if it has not fired. Cancelling a key with no pending timer does
    /// nothing.
    pub fn cancel(&mut self, key: impl Into<String>) {
        let key = key.into();
        match check_timer_key(&key) {
            Ok(()) => self.timers.push(StepTimer::Cancel(key)),
            Err(error) => {
                self.error.get_or_insert(error);
            }
        }
    }

    /// Finish the saga after this step: its timers are cancelled, later events and outcomes are
    /// ignored, and its state stays readable until it is pruned ([`Saga::retention`]).
    pub fn finish(&mut self) {
        self.finished = true;
    }

    /// Forget named subject `subject`, as [`crate::Effects::forget`] does: once this step
    /// commits, through the outbox, at least once.
    pub fn forget(&mut self, subject: impl Into<String>) {
        let subject = subject.into();
        match crate::sealed::check_subject(&subject) {
            Ok(()) => self.forgets.push(subject),
            Err(_) => {
                self.error.get_or_insert(KitError::BadSubject { subject });
            }
        }
    }
}

/// A saga's stored form: its state and what the host keeps for it. The erased kit reads and
/// writes it whole, in the transaction of each step.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SagaRecord {
    /// The saga's state; `null` until an event starts it.
    #[serde(default)]
    pub state: Json,
    /// Commands sent so far: the next one's number.
    #[serde(default)]
    pub sent: u64,
    /// The correlation id of the event that started the saga, carried by everything it sends.
    #[serde(default)]
    pub correlation_id: String,
    /// Finished ([`Steps::finish`]): everything after is ignored.
    #[serde(default)]
    pub finished: bool,
    /// Timers set and not yet fired or cancelled, cancelled on finishing.
    #[serde(default)]
    pub timers: BTreeSet<String>,
    /// What the saga's steps followed: the marks of every event delivered to it and of every
    /// command of its that was accepted. Every command it sends carries them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub marks: Vec<Mark>,
}

impl SagaRecord {
    /// The record stored as `json` (`null` for a saga never written).
    pub fn decode(json: &Json) -> Result<Self, KitError> {
        if json.is_null() {
            return Ok(Self::default());
        }
        serde_json::from_value(json.clone()).map_err(|error| KitError::decode("saga record", error))
    }

    fn encode(&self) -> Result<Json, KitError> {
        serde_json::to_value(self).map_err(|error| KitError::encode("saga record", error))
    }
}

// ---------------------------------------------------------------------------------------------
// Builder and kit
// ---------------------------------------------------------------------------------------------

/// An event for the saga: starts it (if `state` is `None`) or runs `on`.
type EventFn<S> = Box<
    dyn Fn(
            &mut Option<<S as Saga>::State>,
            &StreamId,
            &StoredEvent,
            &mut Steps,
        ) -> Result<(), KitError>
        + Send
        + Sync,
>;

/// A command's outcome: decodes the command, and its reply or rejection.
type OutcomeFn<S> = Box<
    dyn Fn(&mut <S as Saga>::State, &Json, &Outcome, &mut Steps) -> Result<(), KitError>
        + Send
        + Sync,
>;

/// Registers what a saga reads and which commands it sends. See
/// [`crate::ModelBuilder::saga`].
pub struct SagaBuilder<S: Saga> {
    pub(crate) sources: Vec<(&'static str, KeysFn, EventFn<S>)>,
    pub(crate) sends: Vec<(&'static str, &'static str, OutcomeFn<S>)>,
    /// (decision, its command, the command's outcome).
    pub(crate) decides: Vec<(&'static str, &'static str, OutcomeFn<S>)>,
    /// (aggregate, rewrite or [`crate::DELETE_REWRITE`], the outcome).
    pub(crate) rewrites: Vec<(&'static str, &'static str, OutcomeFn<S>)>,
}

impl<S: Saga> SagaBuilder<S> {
    pub(crate) fn new() -> Self {
        Self { sources: Vec::new(), sends: Vec::new(), decides: Vec::new(), rewrites: Vec::new() }
    }

    /// Read events of aggregate `A` with `<S as SagaOf<A>>`.
    pub fn of<A>(mut self) -> Self
    where
        A: Aggregate,
        S: SagaOf<A>,
    {
        let keys: KeysFn = Box::new(|source, event| {
            Ok(<S as SagaOf<A>>::keys(&crate::model::envelope::<A>(source, event)?))
        });
        let on: EventFn<S> = Box::new(|state, source, event, steps| {
            let envelope = crate::model::envelope::<A>(source, event)?;
            match state {
                None => *state = <S as SagaOf<A>>::start(&envelope, steps),
                Some(state) => <S as SagaOf<A>>::on(state, &envelope, steps),
            }
            Ok(())
        });
        self.sources.push((A::NAME, keys, on));
        self
    }

    /// Declare that this saga sends command `C` to aggregate `A`, and hears its outcome with
    /// `<S as SagaSends<C>>`.
    pub fn sends<A, C>(mut self) -> Self
    where
        A: Handles<C>,
        C: Command,
        S: SagaSends<C>,
    {
        self.sends.push((A::NAME, C::NAME, outcome::<S, C>()));
        self
    }

    /// Declare that this saga sends decision `D` ([`Steps::decide`]), and hears its outcome with
    /// `<S as SagaSends<D::Command>>`, as for a command.
    pub fn decides<D>(mut self) -> Self
    where
        D: Decision,
        S: SagaSends<D::Command>,
    {
        let command = <D::Command as Command>::NAME;
        self.decides.push((D::NAME, command, outcome::<S, D::Command>()));
        self
    }

    /// Declare that this saga rewrites `R::Of`'s instances with `R` ([`Steps::rewrite`]), and
    /// hears each outcome with `<S as SagaRewrites<R>>`. The model must register `R`.
    pub fn rewrites<R>(mut self) -> Self
    where
        R: Rewrite,
        S: SagaRewrites<R>,
    {
        self.rewrites.push((<R::Of as Aggregate>::NAME, R::NAME, rewrite_outcome::<S, R>()));
        self
    }

    /// Declare that this saga deletes `A`'s instances ([`Steps::delete`]), and hears each outcome
    /// with `<S as SagaDeletes<A>>`. `A` must be declared `.deletable()`.
    pub fn deletes<A>(mut self) -> Self
    where
        A: Aggregate,
        S: SagaDeletes<A>,
    {
        self.rewrites.push((A::NAME, crate::DELETE_REWRITE, delete_outcome::<S, A>()));
        self
    }
}

/// The instance a saga's rewrite went to, and its input: the payload of its outcome.
#[derive(serde::Deserialize)]
struct SentRewrite<I> {
    id: String,
    input: I,
}

fn decode_sent<I: DeserializeOwned>(
    name: &str,
    payload: &Json,
) -> Result<SentRewrite<I>, KitError> {
    serde_json::from_value(payload.clone()).map_err(|error| KitError::decode(name, error))
}

fn decode_done(name: &str, reply: &Json) -> Result<RewriteDone, KitError> {
    serde_json::from_value(reply.clone())
        .map_err(|error| KitError::decode(format!("{name} receipt"), error))
}

fn decode_failure(name: &str, rejection: &Json) -> Result<RewriteFailure, KitError> {
    serde_json::from_value(rejection.clone())
        .map_err(|error| KitError::decode(format!("{name} failure"), error))
}

/// How saga `S` hears the outcome of rewrite `R`.
fn rewrite_outcome<S, R>() -> OutcomeFn<S>
where
    S: SagaRewrites<R>,
    R: Rewrite,
{
    Box::new(|state, payload, outcome, steps| {
        let sent: SentRewrite<R::Input> = decode_sent(R::NAME, payload)?;
        match outcome {
            Outcome::Accepted { reply, .. } => {
                let done = decode_done(R::NAME, reply)?;
                <S as SagaRewrites<R>>::on_rewritten(state, &sent.id, &sent.input, &done, steps);
            }
            Outcome::Rejected { rejection } => {
                let failure = decode_failure(R::NAME, rejection)?;
                <S as SagaRewrites<R>>::on_rewrite_failed(
                    state,
                    &sent.id,
                    &sent.input,
                    &failure,
                    steps,
                );
            }
        }
        Ok(())
    })
}

/// How saga `S` hears the outcome of a delete of an instance of `A`.
fn delete_outcome<S, A>() -> OutcomeFn<S>
where
    S: SagaDeletes<A>,
    A: Aggregate,
{
    Box::new(|state, payload, outcome, steps| {
        let sent: SentRewrite<Json> = decode_sent(crate::DELETE_REWRITE, payload)?;
        match outcome {
            Outcome::Accepted { reply, .. } => {
                let done = decode_done(crate::DELETE_REWRITE, reply)?;
                <S as SagaDeletes<A>>::on_deleted(state, &sent.id, &done, steps);
            }
            Outcome::Rejected { rejection } => {
                let failure = decode_failure(crate::DELETE_REWRITE, rejection)?;
                <S as SagaDeletes<A>>::on_delete_failed(state, &sent.id, &failure, steps);
            }
        }
        Ok(())
    })
}

/// How saga `S` hears the outcome of command `C`.
fn outcome<S, C>() -> OutcomeFn<S>
where
    S: SagaSends<C>,
    C: Command,
{
    Box::new(|state, payload, outcome, steps| {
        let command: C = serde_json::from_value(payload.clone())
            .map_err(|error| KitError::decode(C::NAME, error))?;
        match outcome {
            Outcome::Accepted { reply, .. } => {
                let reply: C::Reply = serde_json::from_value(reply.clone())
                    .map_err(|error| KitError::decode(format!("{} reply", C::NAME), error))?;
                <S as SagaSends<C>>::on_reply(state, &command, &reply, steps);
            }
            Outcome::Rejected { rejection } => {
                let rejection: C::Rejection = serde_json::from_value(rejection.clone())
                    .map_err(|error| KitError::decode(format!("{} rejection", C::NAME), error))?;
                <S as SagaSends<C>>::on_rejection(state, &command, &rejection, steps);
            }
        }
        Ok(())
    })
}

pub(crate) struct SagaKit<S: Saga> {
    pub(crate) sources: BTreeMap<&'static str, EventFn<S>>,
    /// Declared sends: (aggregate, command).
    pub(crate) sends: BTreeSet<(&'static str, &'static str)>,
    /// Declared decisions.
    pub(crate) decides: BTreeSet<&'static str>,
    /// Declared rewrites and deletes: (aggregate, rewrite or [`crate::DELETE_REWRITE`]).
    pub(crate) rewrites: BTreeSet<(&'static str, &'static str)>,
    /// Outcome handlers, by command name, or [`crate::outcome_name`] for a rewrite's.
    pub(crate) outcomes: BTreeMap<String, OutcomeFn<S>>,
    pub(crate) _marker: PhantomData<fn() -> S>,
}

impl<S: Saga> SagaKit<S> {
    fn state(record: &SagaRecord) -> Result<Option<S::State>, KitError> {
        if record.state.is_null() {
            return Ok(None);
        }
        serde_json::from_value(record.state.clone())
            .map(Some)
            .map_err(|error| KitError::decode(format!("saga {} state", S::NAME), error))
    }

    /// Store what a step did: the new state, numbered commands, timers, and finishing.
    fn conclude(
        &self,
        key: &str,
        record: &mut SagaRecord,
        state: &S::State,
        steps: Steps,
        hlc: u64,
    ) -> Result<Reaction, KitError> {
        if let Some(error) = steps.error {
            return Err(error);
        }
        record.state = serde_json::to_value(state)
            .map_err(|error| KitError::encode(format!("saga {} state", S::NAME), error))?;
        let mut reaction = Reaction::default();
        for send in steps.sends {
            if !self.sends.contains(&(send.aggregate, send.command)) {
                return Err(KitError::UndeclaredSagaSend {
                    saga: S::NAME.into(),
                    aggregate: send.aggregate.into(),
                    command: send.command.into(),
                });
            }
            // Steps run once each, in order: the same step always sends with the same number.
            let command_id = reserved_id(&["saga", S::NAME, key, &record.sent.to_string()]);
            record.sent = record.sent.saturating_add(1);
            reaction.outbox.push(Outgoing {
                target: Address::aggregate(send.aggregate, send.id).into(),
                message: Message::Command {
                    command: send.command.to_string(),
                    payload: send.payload,
                    meta: SendMeta {
                        command_id,
                        correlation_id: record.correlation_id.clone(),
                        hlc,
                        marks: record.marks.clone(),
                        ..SendMeta::default()
                    },
                },
            });
        }
        for decide in steps.decides {
            let command_id = reserved_id(&["saga", S::NAME, key, &record.sent.to_string()]);
            record.sent = record.sent.saturating_add(1);
            let meta = SendMeta {
                command_id,
                correlation_id: record.correlation_id.clone(),
                hlc,
                marks: record.marks.clone(),
                ..SendMeta::default()
            };
            reaction.outbox.push(decide.outgoing(S::NAME, &self.decides, meta)?);
        }
        for rewrite in steps.rewrites {
            let id = reserved_id(&["saga", S::NAME, key, &record.sent.to_string()]);
            record.sent = record.sent.saturating_add(1);
            reaction.outbox.push(rewrite.outgoing(S::NAME, &self.rewrites, id)?);
        }
        for subject in steps.forgets {
            reaction.outbox.push(Outgoing {
                target: Address::key(subject.as_str()).into(),
                message: Message::Forget { subject },
            });
        }
        let itself = Address::new(ObjectKind::Saga, S::NAME, key);
        for timer in steps.timers {
            match timer {
                StepTimer::Schedule(timer, when) => {
                    record.timers.insert(timer.clone());
                    let outgoing = Outgoing {
                        target: itself.clone().into(),
                        message: Message::Timeout { key: timer.clone() },
                    };
                    reaction.timers.push(TimerOp::Schedule(Box::new(Timer {
                        key: timer,
                        when,
                        outgoing,
                    })));
                }
                StepTimer::Cancel(timer) => {
                    record.timers.remove(&timer);
                    reaction.timers.push(TimerOp::Cancel(timer));
                }
            }
        }
        if steps.finished {
            record.finished = true;
            for timer in std::mem::take(&mut record.timers) {
                reaction.timers.push(TimerOp::Cancel(timer));
            }
        }
        Ok(reaction)
    }

    /// Run `step` on a started, unfinished saga stored as `stored`; anything else is ignored.
    fn step(
        &self,
        key: &str,
        stored: &mut Json,
        hlc: u64,
        step: impl FnOnce(&mut SagaRecord, &mut S::State, &mut Steps) -> Result<(), KitError>,
    ) -> Result<Reaction, KitError> {
        let mut record = SagaRecord::decode(stored)?;
        let Some(mut state) = Self::state(&record)?.filter(|_| !record.finished) else {
            return Ok(Reaction::default());
        };
        let mut steps = Steps::default();
        step(&mut record, &mut state, &mut steps)?;
        let reaction = self.conclude(key, &mut record, &state, steps, hlc)?;
        *stored = record.encode()?;
        Ok(reaction)
    }
}

impl<S: Saga> ConsumerKit for SagaKit<S> {
    fn kind(&self) -> ObjectKind {
        ObjectKind::Saga
    }

    fn name(&self) -> &'static str {
        S::NAME
    }

    fn rev(&self) -> u32 {
        1
    }

    fn sources(&self) -> Vec<&'static str> {
        self.sources.keys().copied().collect()
    }

    fn initial(&self, _key: &str) -> Result<Json, KitError> {
        Ok(Json::Null)
    }

    fn apply(
        &self,
        key: &str,
        stored: &mut Json,
        source: &StreamId,
        event: &StoredEvent,
        marks: &[Mark],
    ) -> Result<Reaction, KitError> {
        let on =
            self.sources.get(source.aggregate.as_str()).ok_or_else(|| KitError::UnknownSource {
                consumer: S::NAME.into(),
                aggregate: source.aggregate.clone(),
            })?;
        let mut record = SagaRecord::decode(stored)?;
        if record.finished || event.is_dropped() {
            return Ok(Reaction::default());
        }
        let mut state = Self::state(&record)?;
        let started = state.is_none();
        let mut steps = Steps::default();
        on(&mut state, source, event, &mut steps)?;
        let Some(state) = state else {
            // Nothing started: the key stays empty.
            return Ok(Reaction::default());
        };
        if started {
            record.correlation_id = event.meta.correlation_id.clone();
        }
        let dropped = Mark::merge(&mut record.marks, marks.iter().cloned());
        let mut reaction = self.conclude(key, &mut record, &state, steps, event.meta.stamp())?;
        reaction.dropped_marks += dropped;
        *stored = record.encode()?;
        Ok(reaction)
    }

    fn outcome(
        &self,
        key: &str,
        stored: &mut Json,
        command: &str,
        payload: &Json,
        outcome: &Outcome,
        hlc: u64,
    ) -> Result<Reaction, KitError> {
        let handler = self.outcomes.get(command).ok_or_else(|| KitError::UnknownOutcome {
            saga: S::NAME.into(),
            command: command.into(),
        })?;
        self.step(key, stored, hlc, |record, state, steps| {
            if let Outcome::Accepted { marks, .. } = outcome {
                Mark::merge(&mut record.marks, marks.iter().cloned());
            }
            handler(state, payload, outcome, steps)
        })
    }

    fn timeout(
        &self,
        key: &str,
        stored: &mut Json,
        timer: &str,
        hlc: u64,
    ) -> Result<Reaction, KitError> {
        self.step(key, stored, hlc, |record, state, steps| {
            record.timers.remove(timer);
            S::on_timeout(state, timer, steps);
            Ok(())
        })
    }

    fn retention(&self) -> Option<Millis> {
        Some(S::retention())
    }
}
