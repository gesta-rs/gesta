//! Given / when / then specifications over [`Memory`].
//!
//! Panicking is this module's assertion mechanism (like `assert!`), so the crate's panic lints are
//! relaxed here.
#![allow(clippy::panic, clippy::expect_used)]

use std::{collections::BTreeSet, fmt::Debug, marker::PhantomData};

use gesta_core::{
    Address, Aggregate, Command, Compaction, DELETE_REWRITE, Decision, Handles, Json, Millis,
    Model, Rewrite, SendMeta, StreamId, View,
    bindings::{Binding, Queue, Sqlite},
    sealed::{self, SEALED},
};
use gesta_host::{
    CommandRequest, CommandResponse, DecideRequest, Limits, Revealed, RewriteRequest,
    RewriteResponse, reveal,
    watch::{Frame, Mode},
};
use gesta_sqlite_migrations::Migration;
use serde::Serialize;

use crate::{Faults, JournalEntry, Memory, Origin};

fn json<T: Serialize + Debug>(value: &T) -> Json {
    serde_json::to_value(value).unwrap_or_else(|e| panic!("story: cannot encode {value:?}: {e}"))
}

fn meta(command_id: &str) -> SendMeta {
    SendMeta {
        command_id: command_id.to_string(),
        correlation_id: command_id.to_string(),
        ..SendMeta::default()
    }
}

/// `actual` with each sealed value replaced by what it holds, in the form an expected
/// `Sealed` takes: `{to, plain}` for a value, `{to, forgotten: true}` for a forgotten one, and
/// `own` for every aggregate's own subject. So `Sealed::to(s, v)` matches a box of `s` that
/// opens to `v`, and `Sealed::own(v)` one of an own subject.
fn opened(memory: &Memory, mut actual: Json) -> Json {
    let found = reveal::sentinels(&actual);
    if found.is_empty() {
        return actual;
    }
    let answers =
        memory.reveal(&found).unwrap_or_else(|e| panic!("story: revealing sealed values: {e}"));
    let mut answers = answers.into_iter();
    let _ = sealed::visit_mut::<()>(&mut actual, &mut |value: &mut Json| {
        let to = value
            .get(SEALED)
            .and_then(|sealed| sealed.get("to"))
            .and_then(Json::as_str)
            .unwrap_or_default()
            .to_string();
        let shown = if to.starts_with("o:") { "own".to_string() } else { to.clone() };
        *value = match answers.next() {
            Some(Ok(Revealed::Value(plain))) => {
                serde_json::json!({ SEALED: { "to": shown, "plain": plain } })
            }
            Some(Ok(Revealed::Forgotten)) => {
                serde_json::json!({ SEALED: { "to": shown, "forgotten": true } })
            }
            Some(Err(error)) => panic!("story: a value sealed under {to} did not reveal: {error}"),
            None => panic!("story: a value sealed under {to} was not revealed"),
        };
        Ok(())
    });
    actual
}

/// How [`Then::then_history`] shows a dropped event.
const DROPPED: &str = "(dropped)";

fn describe(events: &[Json]) -> String {
    let parts: Vec<String> = events.iter().map(Json::to_string).collect();
    format!("[{}]", parts.join(", "))
}

/// The given phase of a story: build up history, then `when`.
///
/// ```ignore
/// Story::new(bank_domain::model())
///     .given::<Account>("a-1", [Event::Opened { owner: "ann".into() }])
///     .when::<Account, Withdraw>("a-1", Withdraw { amount: 500 })
///     .then_rejected(Rejection::InsufficientFunds { balance: 0, requested: 500 });
/// ```
pub struct Story {
    memory: Memory,
    seeded: u64,
    sent: u64,
}

impl Story {
    pub fn new(model: Model) -> Self {
        Self::on(Memory::new(model))
    }

    /// Run on a prepared platform (custom limits, faults or clock).
    pub fn on(memory: Memory) -> Self {
        Self { memory, seeded: 0, sent: 0 }
    }

    pub fn memory(&self) -> &Memory {
        &self.memory
    }

    pub fn at(self, now: Millis) -> Self {
        self.memory.set_now(now);
        self
    }

    pub fn with_faults(self, faults: Faults) -> Self {
        self.memory.set_faults(faults);
        self
    }

    pub fn with_limits(self, limits: Limits) -> Self {
        self.memory.set_limits(limits).unwrap_or_else(|e| panic!("story: limits: {e}"));
        self
    }

    /// Create the stand-in for D1 database `database` with these migrations applied. A
    /// projection writing to a database without its tables dead-letters, failing the story.
    pub fn with_database(self, database: Binding<Sqlite>, migrations: &[Migration]) -> Self {
        self.memory
            .migrate(database.name(), migrations)
            .unwrap_or_else(|e| panic!("story: migrating {database}: {e}"));
        self
    }

    /// History: append these events to `A/id` as if they had happened. Views see them; policies
    /// do not react (history never re-triggers side effects).
    pub fn given<A: Aggregate>(
        mut self,
        id: &str,
        events: impl IntoIterator<Item = A::Event>,
    ) -> Self {
        self.seeded += 1;
        let events: Vec<Json> = events.into_iter().map(|e| json(&e)).collect();
        let stream = StreamId::new(A::NAME, id);
        let command_id = format!("story-given-{}", self.seeded);
        match self.memory.record(&stream, &events, &meta(&command_id)) {
            Ok(CommandResponse::Accepted { .. }) => {}
            other => panic!("story: given {stream} {}: {other:?}", describe(&events)),
        }
        self.settle("given");
        self
    }

    /// History written by older code: one event of `A` as it was stored, at revision `rev` of
    /// `kind`, e.g. `given_stored::<Account>("a-1", "Opened", 1, json!({…}))`. It is stored as
    /// given and upcast whenever it is read, by the aggregate and by views alike.
    pub fn given_stored<A: Aggregate>(
        mut self,
        id: &str,
        kind: &str,
        rev: u32,
        payload: Json,
    ) -> Self {
        self.seeded += 1;
        let stream = StreamId::new(A::NAME, id);
        let command_id = format!("story-given-{}", self.seeded);
        let stored = [(kind.to_string(), rev, payload)];
        match self.memory.record_stored(&stream, &stored, &meta(&command_id)) {
            Ok(CommandResponse::Accepted { .. }) => {}
            other => panic!("story: given stored {stream} {kind} rev {rev}: {other:?}"),
        }
        self.settle("given");
        self
    }

    /// History made by a command, which must be accepted. Policies do react to it.
    pub fn given_command<A, C>(mut self, id: &str, command: C) -> Self
    where
        A: Handles<C>,
        C: Command,
    {
        self.sent += 1;
        let command_id = format!("story-cmd-{}", self.sent);
        self.given_command_as::<A, C>(&command_id, id, command)
    }

    /// Like [`Story::given_command`] with an explicit command id.
    pub fn given_command_as<A, C>(self, command_id: &str, id: &str, command: C) -> Self
    where
        A: Handles<C>,
        C: Command,
    {
        match self.send::<A, C>(command_id, id, &command) {
            CommandResponse::Accepted { .. } => {}
            other => panic!("story: given {} {command:?} to {}/{id}: {other:?}", C::NAME, A::NAME),
        }
        self.settle("given");
        self
    }

    /// Move time forward `millis`, then settle: the timers due by then fire. (Settling alone
    /// never moves time to a timer.)
    pub fn wait(self, millis: Millis) -> Self {
        self.memory.advance(millis);
        self.settle("wait");
        self
    }

    /// Deploy a new version of the model over the same storage.
    pub fn upgrade(self, model: Model) -> Self {
        self.memory.upgrade(model);
        self
    }

    /// Forget named subject `subject`, as a client does ([`Memory::forget`]), then settle.
    pub fn forget(self, subject: &str) -> Self {
        self.memory.forget(subject).unwrap_or_else(|e| panic!("story: forget {subject}: {e}"));
        self.settle("forget");
        self
    }

    /// Rewrite `R::Of`'s instance `id` with `input`, as a client does, waiting until it is done
    /// however long it runs in the background ([`Memory::rewrite_waiting`]); then settle. A
    /// rewrite that fails, or is refused, fails the story. Assert what is stored with
    /// [`Then::then_history`].
    pub fn rewrite<R: Rewrite>(mut self, id: &str, input: &R::Input) -> Self {
        self.sent += 1;
        let aggregate = <R::Of as Aggregate>::NAME;
        let request = RewriteRequest {
            rewrite: R::NAME.to_string(),
            input: json(input),
            id: format!("story-rewrite-{}", self.sent),
        };
        let what = format!("rewrite {} of {aggregate}/{id}", R::NAME);
        self.rewrite_as(&Address::aggregate(aggregate, id), &request, &what)
    }

    /// Delete `A`'s instance `id` ([`DELETE_REWRITE`]), as [`Story::rewrite`] rewrites one.
    pub fn delete<A: Aggregate>(mut self, id: &str) -> Self {
        self.sent += 1;
        let request = RewriteRequest {
            rewrite: DELETE_REWRITE.to_string(),
            input: Json::Null,
            id: format!("story-rewrite-{}", self.sent),
        };
        let what = format!("delete of {}/{id}", A::NAME);
        self.rewrite_as(&Address::aggregate(A::NAME, id), &request, &what)
    }

    fn rewrite_as(self, target: &Address, request: &RewriteRequest, what: &str) -> Self {
        match self.memory.rewrite_waiting(target, request) {
            Ok(RewriteResponse::Done { .. }) => {}
            other => panic!("story: {what}: {other:?}"),
        }
        self.settle(what);
        self
    }

    /// Compact `C::Of`'s instance `id`, as a client does ([`Memory::compact`]), then settle: what
    /// the roll-up stands for is removed, unless something still needs it. A roll-up that is
    /// refused fails the story, as does one that loses part of the state. Assert what is stored
    /// with [`Then::then_history`].
    pub fn compact<C: Compaction>(self, id: &str) -> Self {
        let address = Address::aggregate(<C::Of as Aggregate>::NAME, id);
        self.memory
            .compact(&address)
            .unwrap_or_else(|e| panic!("story: compact {address} ({}): {e}", C::NAME));
        self.settle("compact");
        self
    }

    /// Watch view key `V/key`'s state from here on, as a client does; assert what it showed
    /// with [`Then::then_watched`].
    pub fn watch_view<V: View>(self, key: &str) -> Self {
        let address = Address::view(V::NAME, key);
        self.memory
            .hold_watch(&address, Mode::State)
            .unwrap_or_else(|e| panic!("story: watch_view {address}: {e}"));
        self
    }

    /// The command under test. Everything it causes (after settling) must then be asserted.
    pub fn when<A, C>(mut self, id: &str, command: C) -> Then<C>
    where
        A: Handles<C>,
        C: Command,
    {
        self.sent += 1;
        let command_id = format!("story-cmd-{}", self.sent);
        self.when_as::<A, C>(&command_id, id, command)
    }

    /// Like [`Story::when`] with an explicit command id (resends, reused ids).
    pub fn when_as<A, C>(self, command_id: &str, id: &str, command: C) -> Then<C>
    where
        A: Handles<C>,
        C: Command,
    {
        let start = self.memory.journal_len();
        let response = self.send::<A, C>(command_id, id, &command);
        self.settle("when");
        Then {
            window: Some(Window {
                story: self,
                start,
                response,
                outcome_asserted: false,
                asserted_streams: BTreeSet::new(),
                asserted_entries: BTreeSet::new(),
                asserted_queues: BTreeSet::new(),
            }),
            _command: PhantomData,
        }
    }

    /// The decision under test, sent as a client sends one ([`Memory::decide`]). Everything it
    /// causes (after settling) must then be asserted, each part's events included.
    pub fn decide<D: Decision>(mut self, command: D::Command) -> Then<D::Command> {
        self.sent += 1;
        let command_id = format!("story-cmd-{}", self.sent);
        self.decide_as::<D>(&command_id, command)
    }

    /// Like [`Story::decide`] with an explicit command id (resends, reused ids).
    pub fn decide_as<D: Decision>(self, command_id: &str, command: D::Command) -> Then<D::Command> {
        let start = self.memory.journal_len();
        let request = DecideRequest {
            decision: D::NAME.to_string(),
            payload: json(&command),
            meta: meta(command_id),
        };
        let response = self
            .memory
            .decide(&request)
            .unwrap_or_else(|e| panic!("story: decision {} {command:?} failed: {e}", D::NAME));
        self.settle("decide");
        Then {
            window: Some(Window {
                story: self,
                start,
                response,
                outcome_asserted: false,
                asserted_streams: BTreeSet::new(),
                asserted_entries: BTreeSet::new(),
                asserted_queues: BTreeSet::new(),
            }),
            _command: PhantomData,
        }
    }

    fn send<A, C>(&self, command_id: &str, id: &str, command: &C) -> CommandResponse
    where
        A: Handles<C>,
        C: Command,
    {
        let request = CommandRequest {
            command: C::NAME.to_string(),
            payload: json(command),
            meta: meta(command_id),
        };
        self.memory.send(&Address::aggregate(A::NAME, id), &request).unwrap_or_else(|e| {
            panic!("story: {} {command:?} to {}/{id} failed: {e}", C::NAME, A::NAME)
        })
    }

    fn settle(&self, phase: &str) {
        self.memory.settle().unwrap_or_else(|e| panic!("story: settling after {phase}: {e}"));
    }
}

struct Window {
    story: Story,
    start: usize,
    response: CommandResponse,
    outcome_asserted: bool,
    asserted_streams: BTreeSet<StreamId>,
    asserted_entries: BTreeSet<usize>,
    asserted_queues: BTreeSet<String>,
}

impl Window {
    fn entries(&self) -> Vec<(usize, JournalEntry)> {
        let start = self.start;
        self.story
            .memory
            .journal_since(start)
            .into_iter()
            .enumerate()
            .map(|(offset, entry)| (start + offset, entry))
            .collect()
    }

    fn committed(&self, stream: &StreamId) -> Vec<Json> {
        self.entries()
            .into_iter()
            .filter_map(|(_, entry)| match entry {
                JournalEntry::Committed { stream: s, events, .. } if &s == stream => Some(events),
                _ => None,
            })
            .flatten()
            .map(|event| event.payload)
            .collect()
    }

    /// Messages queue `name` received after `when`, once each (a redelivery has the same id).
    fn enqueued(&self, name: &str) -> Vec<Json> {
        let mut seen = BTreeSet::new();
        self.entries()
            .into_iter()
            .filter_map(|(_, entry)| match entry {
                JournalEntry::Enqueued { queue, message, .. } if queue == name => {
                    seen.insert(message.id.clone()).then_some(message.body)
                }
                _ => None,
            })
            .collect()
    }

    /// Every event committed, rejection made and message enqueued after `when` must have been
    /// asserted, and no message may have been dead-lettered.
    fn verify(&self) {
        let mut problems = Vec::new();
        match &self.response {
            CommandResponse::Rejected { rejection } if !self.outcome_asserted => problems.push(format!(
                "the command was rejected with {rejection} (assert it with then_rejected)"
            )),
            CommandResponse::CommandIdReused { command_id } if !self.outcome_asserted => problems.push(
                format!("command id {command_id} was refused as reused (assert it with then_command_id_reused)"),
            ),
            _ => {}
        }
        let mut streams = BTreeSet::new();
        let mut queues = BTreeSet::new();
        for (index, entry) in self.entries() {
            match entry {
                JournalEntry::Enqueued { queue, .. } if !self.asserted_queues.contains(&queue) => {
                    queues.insert(queue);
                }
                JournalEntry::Committed { stream, .. } => {
                    if !self.asserted_streams.contains(&stream) {
                        streams.insert(stream);
                    }
                }
                JournalEntry::Rejected { target, command, rejection, origin }
                    if !self.asserted_entries.contains(&index) =>
                {
                    let from = match origin {
                        Origin::Delivery { from } => from,
                        Origin::Timer => "a timer".to_string(),
                        Origin::Client | Origin::Seed | Origin::Decision { .. } => continue,
                    };
                    problems.push(format!(
                        "{target} rejected {command} sent by {from} with {rejection} (assert it with then_rejected_by)"
                    ));
                }
                JournalEntry::Refused { object, reason } => {
                    problems.push(format!("{object} refused {reason}"));
                }
                JournalEntry::DeadLettered { from, dead } => problems.push(format!(
                    "{from} dead-lettered a message to {} after {} attempts: {}",
                    dead.target, dead.attempts, dead.error
                )),
                _ => {}
            }
        }
        for stream in streams {
            problems.push(format!(
                "{stream} committed {} (assert them with then_events)",
                describe(&self.committed(&stream))
            ));
        }
        for queue in queues {
            problems.push(format!(
                "queue {queue} received {} (assert them with then_enqueued)",
                describe(&self.enqueued(&queue))
            ));
        }
        if !problems.is_empty() {
            panic!("story: unasserted outcomes:\n  - {}", problems.join("\n  - "));
        }
    }
}

/// The then phase: assertions about what `when` caused. Dropping it checks nothing was left
/// unasserted; chaining another `when` checks first.
pub struct Then<C: Command> {
    window: Option<Window>,
    _command: PhantomData<fn() -> C>,
}

impl<C: Command> Then<C> {
    fn window(&mut self) -> &mut Window {
        self.window.as_mut().expect("story window is present until the story ends")
    }

    pub fn memory(&self) -> &Memory {
        &self.window.as_ref().expect("story window is present until the story ends").story.memory
    }

    /// Exactly these events were committed to `A/id` after `when` (including by policies).
    pub fn then_events<A: Aggregate>(
        mut self,
        id: &str,
        events: impl IntoIterator<Item = A::Event>,
    ) -> Self {
        let stream = StreamId::new(A::NAME, id);
        let expected: Vec<Json> = events.into_iter().map(|e| json(&e)).collect();
        let window = self.window();
        let memory = &window.story.memory;
        let actual: Vec<Json> =
            window.committed(&stream).into_iter().map(|e| opened(memory, e)).collect();
        if actual != expected {
            panic!(
                "story: then_events {stream}:\n  expected {}\n  actual   {}",
                describe(&expected),
                describe(&actual)
            );
        }
        window.asserted_streams.insert(stream);
        self
    }

    /// Exactly these messages reached `queue` after `when`, in order, each once.
    pub fn then_enqueued<M: Serialize + Debug + 'static>(
        mut self,
        queue: Binding<Queue<M>>,
        messages: impl IntoIterator<Item = M>,
    ) -> Self {
        let expected: Vec<Json> = messages.into_iter().map(|m| json(&m)).collect();
        let window = self.window();
        let memory = &window.story.memory;
        let actual: Vec<Json> =
            window.enqueued(queue.name()).into_iter().map(|m| opened(memory, m)).collect();
        if actual != expected {
            panic!(
                "story: then_enqueued {queue}:\n  expected {}\n  actual   {}",
                describe(&expected),
                describe(&actual)
            );
        }
        window.asserted_queues.insert(queue.name().to_string());
        self
    }

    /// The command was accepted with this reply.
    pub fn then_reply(mut self, reply: C::Reply) -> Self {
        let expected = json(&reply);
        let window = self.window();
        let memory = &window.story.memory;
        match &window.response {
            CommandResponse::Accepted { receipt }
                if opened(memory, receipt.reply.clone()) == expected => {}
            other => panic!("story: then_reply: expected reply {expected}, got {other:?}"),
        }
        window.outcome_asserted = true;
        self
    }

    /// The command was rejected with exactly this rejection.
    pub fn then_rejected(mut self, rejection: C::Rejection) -> Self {
        let expected = json(&rejection);
        let window = self.window();
        match &window.response {
            CommandResponse::Rejected { rejection } if *rejection == expected => {}
            other => panic!("story: then_rejected: expected rejection {expected}, got {other:?}"),
        }
        window.outcome_asserted = true;
        self
    }

    /// The command id had been used for this same command: the original receipt came back.
    pub fn then_duplicate(mut self) -> Self {
        let window = self.window();
        match &window.response {
            CommandResponse::Accepted { receipt } if receipt.duplicate => {}
            other => panic!("story: then_duplicate: expected the original receipt, got {other:?}"),
        }
        window.outcome_asserted = true;
        self
    }

    /// The command id had been used for a different command, so it was refused.
    pub fn then_command_id_reused(mut self) -> Self {
        let window = self.window();
        match &window.response {
            CommandResponse::CommandIdReused { .. } => {}
            other => panic!("story: then_command_id_reused: got {other:?}"),
        }
        window.outcome_asserted = true;
        self
    }

    /// A command a policy sent to `A/id`, or a timer `A/id` scheduled for itself, was rejected
    /// with this rejection.
    pub fn then_rejected_by<A, C2>(mut self, id: &str, rejection: C2::Rejection) -> Self
    where
        A: Handles<C2>,
        C2: Command,
    {
        let target = Address::aggregate(A::NAME, id);
        let expected = json(&rejection);
        let window = self.window();
        let found = window.entries().into_iter().find_map(|(index, entry)| match entry {
            JournalEntry::Rejected {
                target: t,
                command,
                rejection,
                origin: Origin::Delivery { .. } | Origin::Timer,
            } if t == target
                && command == C2::NAME
                && rejection == expected
                && !window.asserted_entries.contains(&index) =>
            {
                Some(index)
            }
            _ => None,
        });
        let Some(index) = found else {
            panic!(
                "story: then_rejected_by: no rejection of {} on {target} with {expected}",
                C2::NAME
            )
        };
        window.asserted_entries.insert(index);
        self
    }

    /// The view key's current state.
    pub fn then_view<V: View>(self, key: &str, state: V::State) -> Self {
        let expected = json(&state);
        let address = Address::view(V::NAME, key);
        let actual = self
            .memory()
            .read(&address)
            .unwrap_or_else(|e| panic!("story: then_view {address}: {e}"))
            .state;
        let actual = opened(self.memory(), actual);
        if actual != expected {
            panic!("story: then_view {address}:\n  expected {expected}\n  actual   {actual}");
        }
        self
    }

    /// Every watch of view key `V/key` ([`Story::watch_view`]) showed exactly these states, in
    /// order, from the one it opened with.
    pub fn then_watched<V: View>(
        self,
        key: &str,
        states: impl IntoIterator<Item = V::State>,
    ) -> Self {
        let address = Address::view(V::NAME, key);
        let expected = Json::Array(states.into_iter().map(|state| json(&state)).collect());
        let shown = self.memory().watched(&address).into_iter().filter_map(|frame| match frame {
            Frame::State { state, .. } => Some(opened(self.memory(), state)),
            Frame::Events { .. } | Frame::Live { .. } => None,
        });
        let actual = Json::Array(shown.collect());
        if actual != expected {
            let name = self.memory().model().object_name(&address);
            panic!("story: then_watched {name}:\n  expected {expected}\n  actual   {actual}");
        }
        self
    }

    /// `sql`, run against database `database`, returns exactly these rows (JSON objects keyed by
    /// column name).
    pub fn then_rows(
        self,
        database: Binding<Sqlite>,
        sql: &str,
        rows: impl IntoIterator<Item = Json>,
    ) -> Self {
        let expected: Vec<Json> = rows.into_iter().collect();
        let actual = self
            .memory()
            .query(database.name(), sql, [])
            .unwrap_or_else(|e| panic!("story: then_rows {database}: {e}"));
        if actual != expected {
            panic!(
                "story: then_rows {database} `{sql}`:\n  expected {}\n  actual   {}",
                describe(&expected),
                describe(&actual)
            );
        }
        self
    }

    /// `A/id`'s whole history is stored as exactly these entries, archived ones included:
    /// each event's payload as stored, with sealed values opened as [`Then::then_events`] opens
    /// them, or `None` for a dropped event in its place ([`Story::rewrite`], [`Story::delete`]).
    /// An event stored at an older revision matches only if its stored payload equals the
    /// expected event's.
    pub fn then_history<A: Aggregate>(
        mut self,
        id: &str,
        entries: impl IntoIterator<Item = Option<A::Event>>,
    ) -> Self {
        let stream = StreamId::new(A::NAME, id);
        let shown = |entry: Option<Json>| entry.unwrap_or_else(|| Json::from(DROPPED));
        let expected: Vec<Json> =
            entries.into_iter().map(|entry| shown(entry.map(|e| json(&e)))).collect();
        let memory = &self.window().story.memory;
        let stored = memory
            .events(&stream)
            .unwrap_or_else(|e| panic!("story: then_history {stream}: reading history: {e}"));
        let actual: Vec<Json> = stored
            .into_iter()
            .map(|event| shown((!event.is_dropped()).then(|| opened(memory, event.payload))))
            .collect();
        if actual != expected {
            panic!(
                "story: then_history {stream}:\n  expected {}\n  actual   {}",
                describe(&expected),
                describe(&actual)
            );
        }
        self
    }

    /// Named subject `subject` is forgotten: its key object holds a tombstone.
    pub fn then_forgotten(self, subject: &str) -> Self {
        let forgotten = self
            .memory()
            .forgotten(subject)
            .unwrap_or_else(|e| panic!("story: then_forgotten {subject}: {e}"));
        if !forgotten {
            panic!("story: then_forgotten: {subject} was not forgotten");
        }
        self
    }

    /// The aggregate instance's current state.
    pub fn then_state<A: Aggregate>(self, id: &str, state: A::State) -> Self {
        let expected = json(&state);
        let address = Address::aggregate(A::NAME, id);
        let actual = self
            .memory()
            .read(&address)
            .unwrap_or_else(|e| panic!("story: then_state {address}: {e}"))
            .state;
        let actual = opened(self.memory(), actual);
        if actual != expected {
            panic!("story: then_state {address}:\n  expected {expected}\n  actual   {actual}");
        }
        self
    }

    /// Check this step, then move time forward `millis` and settle: the timers due by then fire,
    /// and what they cause is asserted next, as what a `when` caused is.
    pub fn wait(mut self, millis: Millis) -> Self {
        let window = self.window.take().expect("story window is present until the story ends");
        window.verify();
        let Window { story, response, .. } = window;
        let start = story.memory.journal_len();
        story.memory.advance(millis);
        story.settle("wait");
        self.window = Some(Window {
            story,
            start,
            response,
            outcome_asserted: true,
            asserted_streams: BTreeSet::new(),
            asserted_entries: BTreeSet::new(),
            asserted_queues: BTreeSet::new(),
        });
        self
    }

    /// Check this step, then send the next command under test.
    pub fn when<A, C2>(mut self, id: &str, command: C2) -> Then<C2>
    where
        A: Handles<C2>,
        C2: Command,
    {
        self.finish().when::<A, C2>(id, command)
    }

    /// Check this step, then send the next command under test with an explicit id.
    pub fn when_as<A, C2>(mut self, command_id: &str, id: &str, command: C2) -> Then<C2>
    where
        A: Handles<C2>,
        C2: Command,
    {
        self.finish().when_as::<A, C2>(command_id, id, command)
    }

    /// Check this step, then send the next decision under test.
    pub fn decide<D: Decision>(mut self, command: D::Command) -> Then<D::Command> {
        self.finish().decide::<D>(command)
    }

    /// Check this step, then send the next decision under test with an explicit id.
    pub fn decide_as<D: Decision>(
        mut self,
        command_id: &str,
        command: D::Command,
    ) -> Then<D::Command> {
        self.finish().decide_as::<D>(command_id, command)
    }

    fn finish(&mut self) -> Story {
        let window = self.window.take().expect("story window is present until the story ends");
        window.verify();
        window.story
    }
}

impl<C: Command> Drop for Then<C> {
    fn drop(&mut self) {
        if let Some(window) = self.window.take()
            && !std::thread::panicking()
        {
            window.verify();
        }
    }
}
