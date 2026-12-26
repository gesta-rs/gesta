//! The model registry: typed registration at the edges, JSON kits in the middle.

use std::{
    borrow::Cow,
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    fmt,
    marker::PhantomData,
    sync::Arc,
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{
    Address, Aggregate, AggregateKit, Command, Commit, ConsumerKit, Context, Cx, DELETE_REWRITE,
    DecisionTag, DefinitionError, Effects, Envelope, Event, EventMeta, HandleInput, Handled,
    Handler, Handles, Json, Keys, KitError, Mark, Message, ObjectKind, Outgoing, Path, Plan,
    Policy, PolicyOf, Projection, ProjectionOf, Reaction, RecordInput, Route, Saga, SagaBuilder,
    SendMeta, Sql, StoredEvent, StreamId, Target, Timer, TimerOp, View, ViewOf, WIRE_REV,
    bindings::{Binding, BindingKind, Dialect, Queue, RequiredBinding, check_binding_name},
    compaction::{
        Compaction, CompactionBuilder, CompactionKit, CompactionKitImpl, ProjectRecallFn, RecallOf,
        Recalled,
    },
    decision::{Decision, DecisionBuilder, DecisionKit, DecisionKitImpl},
    domain::{PendingTimer, SelfTimers},
    json::reserved_id,
    rewrite::{ProjectRewriteFn, Rewrite, RewriteKit, RewriteKitImpl, RewriteOf, RewriteSql},
    saga::SagaKit,
};

const DEFAULT_BINDING: &str = "DOMAIN";
const MAX_NAME_LEN: usize = 64;

pub(crate) fn decode<T: DeserializeOwned>(
    what: impl fmt::Display,
    value: &Json,
) -> Result<T, KitError> {
    T::deserialize(value).map_err(|e| KitError::decode(what, e))
}

pub(crate) fn encode<T: Serialize>(what: impl fmt::Display, value: &T) -> Result<Json, KitError> {
    serde_json::to_value(value).map_err(|e| KitError::encode(what, e))
}

/// Decode an event of `A` as stored at revision `rev` of `kind`: the one place stored events are
/// read, so every reader upcasts them the same way.
pub fn decode_stored<A: Aggregate>(
    kind: &str,
    rev: u32,
    payload: &Json,
) -> Result<A::Event, KitError> {
    let upcasters = <A::Event as Event>::upcasters();
    let (read, payload) = crate::upcast::upcast(upcasters, A::NAME, kind, rev, payload)?;
    let event: A::Event = decode(format_args!("{} event {kind}", A::NAME), &payload)?;
    if event.rev() != read {
        return Err(KitError::Revision {
            aggregate: A::NAME.into(),
            kind: kind.into(),
            stored: rev,
            read,
            current: event.rev(),
        });
    }
    Ok(event)
}

/// A stored event of `source` as its consumers see it: decoded through `A`'s upcasters, with the
/// envelope's stamp ([`EventMeta::stamp`]).
pub fn envelope<A: Aggregate>(
    source: &StreamId,
    event: &StoredEvent,
) -> Result<Envelope<A::Event>, KitError> {
    Ok(Envelope {
        stream: source.clone(),
        seq: event.seq,
        at: event.meta.at,
        hlc: event.meta.stamp(),
        command_id: event.meta.command_id.clone(),
        correlation_id: event.meta.correlation_id.clone(),
        event: decode_stored::<A>(&event.kind, event.rev, &event.payload)?,
    })
}

/// Encodes then decodes `value`, checking the JSON is stable (what a host will store and reload).
fn round_trip<T: Serialize + DeserializeOwned>(value: &T) -> Result<(), String> {
    let json = serde_json::to_value(value).map_err(|e| e.to_string())?;
    let back: T = T::deserialize(&json).map_err(|e| e.to_string())?;
    let again = serde_json::to_value(&back).map_err(|e| e.to_string())?;
    if again == json { Ok(()) } else { Err(format!("{json} decoded and re-encoded as {again}")) }
}

/// Validate a model definition name before using it in an address or an admin request.
pub fn check_name(name: &str) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("must not be empty");
    }
    if name.len() > MAX_NAME_LEN {
        return Err("must be at most 64 characters");
    }
    if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-') {
        return Err("may only contain ASCII letters, digits, '_' and '-'");
    }
    Ok(())
}

fn check_model_name(name: &str) -> Result<(), &'static str> {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() => {}
        _ => return Err("must start with an ASCII letter (it prefixes a JavaScript class name)"),
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err("may only contain ASCII letters, digits and '_'");
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Subscriptions: computed by consumers, evaluated by aggregates at commit time.
// ---------------------------------------------------------------------------------------------

pub(crate) type KeysFn =
    Box<dyn Fn(&StreamId, &StoredEvent) -> Result<Keys, KitError> + Send + Sync>;

struct Subscription {
    kind: ObjectKind,
    name: &'static str,
    keys: KeysFn,
    /// A view declared [`ViewBuilder::keyed_by_source`]: every key is the event's stream id.
    keyed_by_source: bool,
    /// A view declared [`ViewBuilder::unordered`]: commits make no marks for it.
    unordered: bool,
    /// A view declared [`ViewBuilder::split`]: each key is this many partitions.
    split: Option<u32>,
}

impl Subscription {
    /// Whether deliveries to this subscriber's keys make marks: a view's, unless it opted out
    /// or is keyed by source (no other stream shares its keys, so per-source order suffices).
    fn ordered(&self) -> bool {
        self.kind == ObjectKind::View && !self.unordered && !self.keyed_by_source
    }

    /// What `event` of `stream` delivers to this subscriber: one message per key.
    fn deliver(
        &self,
        stream: &StreamId,
        event: &StoredEvent,
        outbox: &mut Vec<Outgoing>,
    ) -> Result<(), KitError> {
        // A dropped event's keys are unknown: it reaches only where its delivery was staged.
        if event.is_dropped() {
            return Ok(());
        }
        for key in (self.keys)(stream, event)?.iter() {
            if self.keyed_by_source && key != stream.id {
                return Err(KitError::KeyedBySource {
                    view: self.name.into(),
                    stream: stream.to_string(),
                    key: key.into(),
                });
            }
            let target = match self.split {
                Some(parts) => {
                    let part = crate::directory::partition_of(stream, parts);
                    Address::part(self.name, part, key)
                }
                None => Address::new(self.kind, self.name, key),
            };
            outbox.push(Outgoing {
                target: target.into(),
                message: Message::Event {
                    source: stream.clone(),
                    event: event.clone(),
                    marks: Vec::new(),
                    group: None,
                },
            });
        }
        Ok(())
    }
}

type ProjectFn = Box<dyn Fn(&StreamId, &StoredEvent) -> Result<Sql, KitError> + Send + Sync>;

/// A projection reading an aggregate: evaluated at commit time, like a subscription.
struct ProjectionSub {
    name: &'static str,
    /// Its lane: the database's binding, or the handler projection's store.
    target: Target,
    /// How a SQL projection projects an event; `None` for a handler projection, whose lane
    /// carries the event itself.
    project: Option<ProjectFn>,
    /// A SQL projection's [`RewriteOf`] handler, if it declared one
    /// ([`ProjectionBuilder::rewrites`]).
    rewrite: Option<ProjectRewriteFn>,
    /// A SQL projection's [`RecallOf`] handler, if it declared one
    /// ([`ProjectionBuilder::recalls`]).
    recall: Option<ProjectRecallFn>,
    /// Declared [`ProjectionBuilder::unordered`], or a handler projection: commits make no marks
    /// for it.
    unordered: bool,
}

impl ProjectionSub {
    /// What `event` of `stream` sends down the projection's lane: the statements it projects, as
    /// one message, or for a handler projection the event itself.
    fn deliver(
        &self,
        stream: &StreamId,
        event: &StoredEvent,
        outbox: &mut Vec<Outgoing>,
    ) -> Result<(), KitError> {
        if event.is_dropped() {
            return Ok(());
        }
        let Some(project) = &self.project else {
            outbox.push(Outgoing {
                target: self.target.clone(),
                message: Message::Sink {
                    projection: self.name.to_string(),
                    source: stream.clone(),
                    event: event.clone(),
                },
            });
            return Ok(());
        };
        let sql = project(stream, event)?;
        if let Some(error) = sql.error {
            return Err(KitError::Projection { projection: self.name.into(), error });
        }
        if !sql.statements.is_empty() {
            outbox.push(Outgoing {
                target: self.target.clone(),
                message: Message::Project {
                    projection: self.name.to_string(),
                    source: stream.clone(),
                    seq: event.seq,
                    statements: sql.statements,
                    marks: Vec::new(),
                    rewritten: Vec::new(),
                },
            });
        }
        Ok(())
    }
}

/// The marks a delivery of this commit carries: at a view key or projection, the inherited
/// marks addressed to it (less its own stream's, which per-source order covers); at a policy or
/// saga, the inherited marks and the commit's routes so far, which its effects follow. Returns
/// how many were dropped to stay under [`crate::MAX_MARKS`].
fn attach_marks(
    out: &mut Outgoing,
    stream: &StreamId,
    inherited: &[Mark],
    routes: &[Mark],
) -> usize {
    let addressed = |target: String| -> Vec<Mark> {
        inherited
            .iter()
            .filter(|mark| mark.target == target && mark.source != *stream)
            .cloned()
            .collect()
    };
    match (&out.target, &mut out.message) {
        (Target::Object(address), Message::Event { marks, .. }) => match address.kind {
            ObjectKind::View => {
                *marks = addressed(Mark::view_target(&address.name, &address.key));
                0
            }
            _ => {
                *marks = inherited.to_vec();
                Mark::merge(marks, routes.iter().cloned())
            }
        },
        (_, Message::Project { projection, marks, .. }) => {
            *marks = addressed(Mark::projection_target(projection));
            0
        }
        _ => 0,
    }
}

// ---------------------------------------------------------------------------------------------
// Aggregates
// ---------------------------------------------------------------------------------------------

enum Outcome<A: Aggregate> {
    Rejected(Json),
    Accepted { state: A::State, events: Vec<A::Event>, reply: Json },
}

type CommandFn<A> = Box<
    dyn Fn(&<A as Aggregate>::State, &Json, &Cx<'_>) -> Result<Outcome<A>, KitError> + Send + Sync,
>;

/// Registers the commands an aggregate handles. See [`ModelBuilder::aggregate`].
pub struct AggregateBuilder<A: Aggregate> {
    commands: Vec<(&'static str, CommandFn<A>)>,
    deletable: bool,
}

impl<A: Aggregate> AggregateBuilder<A> {
    /// Allow an instance to be deleted: every event dropped, its state back to `initial()`,
    /// its receipts blanked, its timers removed and its own subject forgotten, its version kept.
    /// Every projection of the aggregate must then declare a rewrite handler
    /// ([`ProjectionBuilder::rewrites`]).
    pub fn deletable(mut self) -> Self {
        self.deletable = true;
        self
    }

    /// Route command `C` to `<A as Handles<C>>::decide`.
    pub fn handles<C>(mut self) -> Self
    where
        C: Command,
        A: Handles<C>,
    {
        let handler: CommandFn<A> = Box::new(|state, payload, cx| {
            let command: C = decode(format_args!("command {}", C::NAME), payload)?;
            match <A as Handles<C>>::decide(state, &command, cx) {
                Err(rejection) => Ok(Outcome::Rejected(encode(
                    format_args!("{} rejection", C::NAME),
                    &rejection,
                )?)),
                Ok(events) => {
                    let mut next = state.clone();
                    for event in &events {
                        A::evolve(&mut next, event);
                    }
                    let reply = <A as Handles<C>>::reply(&next, &events);
                    let reply = encode(format_args!("{} reply", C::NAME), &reply)?;
                    Ok(Outcome::Accepted { state: next, events, reply })
                }
            }
        });
        self.commands.push((C::NAME, handler));
        self
    }
}

struct AggregateKitImpl<A: Aggregate> {
    commands: BTreeMap<&'static str, CommandFn<A>>,
    subscriptions: Vec<Subscription>,
    projections: Vec<ProjectionSub>,
    deletable: bool,
    _marker: PhantomData<fn() -> A>,
}

impl<A: Aggregate> AggregateKitImpl<A> {
    fn state(&self, json: Option<&Json>) -> Result<A::State, KitError> {
        match json {
            Some(json) => decode(format_args!("{} state", A::NAME), json),
            None => Ok(A::initial()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn commit(
        &self,
        id: &str,
        version: u64,
        state: &A::State,
        events: &[A::Event],
        reply: Json,
        meta: &SendMeta,
        now: crate::Millis,
        hlc: u64,
        to_policies: bool,
        decision: Option<&DecisionTag>,
    ) -> Result<(Commit, Vec<Mark>), KitError> {
        let stream = StreamId::new(A::NAME, id);
        let mut stored = Vec::with_capacity(events.len());
        for (offset, event) in (0u64..).zip(events) {
            stored.push(StoredEvent {
                seq: version + offset + 1,
                kind: event.kind().to_string(),
                rev: event.rev(),
                payload: encode(format_args!("{} event {}", A::NAME, event.kind()), event)?,
                meta: EventMeta {
                    command_id: meta.command_id.clone(),
                    correlation_id: meta.correlation_id.clone(),
                    at: now,
                    hlc: hlc.saturating_add(offset),
                    decision: decision.cloned(),
                },
            });
        }
        // Fan-out happens here, at commit time, so deliveries are persisted with the events.
        // Each ordered view key and projection an event reaches is a route: a mark later
        // messages of this commit's causal chain carry. Deliveries to unordered ones carry no
        // marks, so they apply as they arrive, whatever token the command was sent after.
        let mut outbox = Vec::new();
        let mut routes = Vec::new();
        let mut dropped_marks = 0;
        for event in &stored {
            let start = outbox.len();
            let mut unordered = Vec::new();
            let route = |target: String| Mark {
                target,
                source: stream.clone(),
                seq: event.seq,
                hlc: event.meta.stamp(),
            };
            for subscription in &self.subscriptions {
                // Recorded history never re-triggers effects: no policy or saga hears it.
                let effects = matches!(subscription.kind, ObjectKind::Policy | ObjectKind::Saga);
                if effects && !to_policies {
                    continue;
                }
                let before = outbox.len();
                subscription.deliver(&stream, event, &mut outbox)?;
                if subscription.ordered() {
                    for out in outbox.get(before..).unwrap_or_default() {
                        if let Some(address) = out.target.object() {
                            routes.push(route(Mark::view_target(&address.name, &address.key)));
                        }
                    }
                } else if subscription.kind == ObjectKind::View {
                    unordered.extend(before..outbox.len());
                }
            }
            for projection in &self.projections {
                let before = outbox.len();
                projection.deliver(&stream, event, &mut outbox)?;
                if projection.unordered {
                    unordered.extend(before..outbox.len());
                } else if outbox.len() > before {
                    routes.push(route(Mark::projection_target(projection.name)));
                }
            }
            for (index, out) in outbox.iter_mut().enumerate().skip(start) {
                if !unordered.contains(&index) {
                    dropped_marks += attach_marks(out, &stream, &meta.marks, &routes);
                }
            }
        }
        let commit = Commit {
            state: encode(format_args!("{} state", A::NAME), state)?,
            version: version + stored.len() as u64,
            events: stored,
            reply,
            outbox,
            timers: Vec::new(),
            forget_self: false,
            dropped_marks,
        };
        Ok((commit, routes))
    }

    /// The timers `decide` scheduled for this instance, as staged by `commit`: each command id
    /// derived from the command's and the timer's position, its stamp after the commit's.
    fn self_timers(
        &self,
        id: &str,
        scheduled: SelfTimers,
        meta: &SendMeta,
        commit: &Commit,
        routes: &[Mark],
        hlc: u64,
    ) -> Result<(Vec<TimerOp>, usize), KitError> {
        if let Some(error) = scheduled.error {
            return Err(error);
        }
        let stamp = commit.events.last().map_or(hlc, |event| event.meta.stamp());
        // A timer's command follows the commit: it waits for what the commit's events reached.
        let mut marks = meta.marks.clone();
        let dropped = Mark::merge(&mut marks, routes.iter().cloned());
        let mut timers = Vec::with_capacity(scheduled.timers.len());
        for (index, (when, command, payload)) in scheduled.timers.into_iter().enumerate() {
            if !self.commands.contains_key(command) {
                return Err(KitError::UnhandledSelfCommand {
                    aggregate: A::NAME.to_string(),
                    command: command.to_string(),
                });
            }
            let command_id = reserved_id(&["self", &meta.command_id, &index.to_string()]);
            timers.push(TimerOp::Schedule(Box::new(Timer {
                key: command_id.clone(),
                when,
                outgoing: Outgoing {
                    target: Address::aggregate(A::NAME, id).into(),
                    message: Message::Command {
                        command: command.to_string(),
                        payload,
                        meta: SendMeta {
                            after: String::new(),
                            command_id,
                            correlation_id: meta.correlation_id.clone(),
                            context: meta.context.clone(),
                            hlc: stamp,
                            marks: marks.clone(),
                        },
                    },
                },
            })));
        }
        let dropped = if timers.is_empty() { 0 } else { dropped };
        Ok((timers, dropped))
    }
}

impl<A: Aggregate> AggregateKit for AggregateKitImpl<A> {
    fn name(&self) -> &'static str {
        A::NAME
    }

    fn state_rev(&self) -> u32 {
        A::STATE_REV
    }

    fn commands(&self) -> Vec<&'static str> {
        self.commands.keys().copied().collect()
    }

    fn initial(&self) -> Result<Json, KitError> {
        encode(format_args!("{} state", A::NAME), &A::initial())
    }

    fn handle(&self, input: HandleInput<'_>) -> Result<Handled, KitError> {
        let command = self.commands.get(input.command).ok_or_else(|| KitError::UnknownCommand {
            aggregate: A::NAME.to_string(),
            command: input.command.to_string(),
        })?;
        let state = self.state(input.state)?;
        let scheduled = RefCell::new(SelfTimers::default());
        let cx = Cx {
            id: input.id,
            version: input.version,
            now: input.now,
            command_id: &input.meta.command_id,
            context: &input.meta.context,
            timers: Some(&scheduled),
        };
        let outcome = command(&state, input.payload, &cx)?;
        match outcome {
            // A rejected decision schedules nothing: its timers are dropped with it.
            Outcome::Rejected(rejection) => Ok(Handled::Rejected { rejection }),
            Outcome::Accepted { state, events, reply } => {
                let (mut commit, routes) = self.commit(
                    input.id,
                    input.version,
                    &state,
                    &events,
                    reply,
                    input.meta,
                    input.now,
                    input.hlc,
                    true,
                    None,
                )?;
                let scheduled = scheduled.into_inner();
                let forget_self = scheduled.forget;
                let (timers, dropped) =
                    self.self_timers(input.id, scheduled, input.meta, &commit, &routes, input.hlc)?;
                commit.timers = timers;
                commit.forget_self = forget_self;
                commit.dropped_marks += dropped;
                Ok(Handled::Accepted(commit))
            }
        }
    }

    fn record(&self, input: RecordInput<'_>) -> Result<Commit, KitError> {
        let mut state = self.state(input.state)?;
        let mut events = Vec::with_capacity(input.events.len());
        for (index, json) in input.events.iter().enumerate() {
            let event: A::Event = match input.stored_as.get(index) {
                Some((kind, rev)) => decode_stored::<A>(kind, *rev, json)?,
                None => decode(format_args!("{} event", A::NAME), json)?,
            };
            A::evolve(&mut state, &event);
            events.push(event);
        }
        // History (seeded or imported) reaches views but never re-triggers policies.
        let (mut commit, _) = self.commit(
            input.id,
            input.version,
            &state,
            &events,
            Json::Null,
            input.meta,
            input.now,
            input.hlc,
            false,
            None,
        )?;
        // History written by older code is stored, and sent, as that code wrote it.
        for (index, ((kind, rev), json)) in input.stored_as.iter().zip(input.events).enumerate() {
            let as_stored = |event: &mut StoredEvent| {
                event.kind.clone_from(kind);
                event.rev = *rev;
                event.payload.clone_from(json);
            };
            // Committed events are in input order.
            let Some(event) = commit.events.get_mut(index) else { continue };
            let seq = event.seq;
            as_stored(event);
            for outgoing in &mut commit.outbox {
                if let Message::Event { event, .. } = &mut outgoing.message
                    && event.seq == seq
                {
                    as_stored(event);
                }
            }
        }
        Ok(commit)
    }

    fn part(&self, input: RecordInput<'_>) -> Result<Commit, KitError> {
        let mut state = self.state(input.state)?;
        let mut events = Vec::with_capacity(input.events.len());
        for json in input.events {
            let event: A::Event = decode(format_args!("{} event", A::NAME), json)?;
            A::evolve(&mut state, &event);
            events.push(event);
        }
        // Decided now, by a decision: its events reach policies and sagas, as a command's do.
        // Every copy of each event keeps the decision, and stands at its last stamp.
        let (commit, _) = self.commit(
            input.id,
            input.version,
            &state,
            &events,
            Json::Null,
            input.meta,
            input.now,
            input.hlc,
            true,
            input.decision,
        )?;
        Ok(commit)
    }

    fn fold(&self, state: Json, events: &[StoredEvent]) -> Result<Json, KitError> {
        let mut state = self.state(Some(&state))?;
        for stored in events.iter().filter(|stored| !stored.is_dropped()) {
            let event = decode_stored::<A>(&stored.kind, stored.rev, &stored.payload)?;
            A::evolve(&mut state, &event);
        }
        encode(format_args!("{} state", A::NAME), &state)
    }

    fn upcast(&self, mut event: StoredEvent) -> Result<StoredEvent, KitError> {
        if event.is_dropped() {
            return Ok(event);
        }
        let upcasters = <A::Event as Event>::upcasters();
        let (rev, payload) =
            crate::upcast::upcast(upcasters, A::NAME, &event.kind, event.rev, &event.payload)?;
        if let Cow::Owned(payload) = payload {
            event.payload = payload;
        }
        event.rev = rev;
        Ok(event)
    }

    fn routes(&self) -> Vec<Route> {
        let views = self.subscriptions.iter().filter(|s| s.kind == ObjectKind::View).map(|s| {
            let path = if s.keyed_by_source { Path::Stream } else { Path::Merge };
            Route { target: Route::view(s.name), path, lane: None, ordered: s.ordered() }
        });
        let projections = self.projections.iter().map(|p| Route {
            target: Route::projection(p.name),
            path: Path::Stream,
            lane: Some(p.target.clone()),
            ordered: !p.unordered,
        });
        views.chain(projections).collect()
    }

    fn route(
        &self,
        target: &str,
        id: &str,
        event: &StoredEvent,
    ) -> Result<Vec<Outgoing>, KitError> {
        let stream = StreamId::new(A::NAME, id);
        let mut outbox = Vec::new();
        for subscription in &self.subscriptions {
            if subscription.kind == ObjectKind::View && Route::view(subscription.name) == target {
                subscription.deliver(&stream, event, &mut outbox)?;
            }
        }
        for projection in &self.projections {
            if Route::projection(projection.name) == target {
                projection.deliver(&stream, event, &mut outbox)?;
            }
        }
        Ok(outbox)
    }

    fn deletable(&self) -> bool {
        self.deletable
    }

    fn view_keys(&self, id: &str, event: &StoredEvent) -> Result<Vec<String>, KitError> {
        let stream = StreamId::new(A::NAME, id);
        let mut outbox = Vec::new();
        for subscription in self.subscriptions.iter().filter(|s| s.kind == ObjectKind::View) {
            subscription.deliver(&stream, event, &mut outbox)?;
        }
        let keys: BTreeSet<String> = outbox
            .iter()
            .filter_map(|out| out.target.object())
            .filter_map(Address::view_target)
            .collect();
        Ok(keys.into_iter().collect())
    }

    fn rewrite_projections(
        &self,
        id: &str,
        old: &StoredEvent,
        new: Option<&StoredEvent>,
    ) -> Result<Vec<RewriteSql>, KitError> {
        let mut fixes = Vec::new();
        for projection in self.projections.iter().filter(|p| p.project.is_some()) {
            fixes.extend(self.rewrite_projection(projection.name, id, old, new)?);
        }
        Ok(fixes)
    }

    fn rewrite_projection(
        &self,
        projection: &str,
        id: &str,
        old: &StoredEvent,
        new: Option<&StoredEvent>,
    ) -> Result<Option<RewriteSql>, KitError> {
        let sql = self.projections.iter().find(|p| p.name == projection && p.project.is_some());
        let Some(sub) = sql.filter(|_| !old.is_dropped()) else { return Ok(None) };
        let failed = |error: String| KitError::Projection { projection: sub.name.into(), error };
        let rewrite = sub
            .rewrite
            .as_ref()
            .ok_or_else(|| failed(format!("declares no rewrite handler for {}", A::NAME)))?;
        let sql = rewrite(&StreamId::new(A::NAME, id), old, new)?;
        if let Some(error) = sql.error {
            return Err(failed(error));
        }
        Ok((!sql.statements.is_empty()).then(|| RewriteSql {
            projection: sub.name.into(),
            target: sub.target.clone(),
            statements: sql.statements,
        }))
    }

    fn recall_projection(
        &self,
        projection: &str,
        id: &str,
        through: u64,
        what: &Recalled<'_>,
    ) -> Result<Option<RewriteSql>, KitError> {
        let sql = self.projections.iter().find(|p| p.name == projection && p.project.is_some());
        let Some(sub) = sql else { return Ok(None) };
        let failed = |error: String| KitError::Projection { projection: sub.name.into(), error };
        let recall = sub
            .recall
            .as_ref()
            .ok_or_else(|| failed(format!("declares no recall handler for {}", A::NAME)))?;
        let sql = recall(&StreamId::new(A::NAME, id), through, what);
        if let Some(error) = sql.error {
            return Err(failed(error));
        }
        Ok((!sql.statements.is_empty()).then(|| RewriteSql {
            projection: sub.name.into(),
            target: sub.target.clone(),
            statements: sql.statements,
        }))
    }

    fn handlers(&self) -> Vec<&'static str> {
        self.projections.iter().filter(|p| p.project.is_none()).map(|p| p.name).collect()
    }

    fn projection_lane(&self, projection: &str) -> Option<String> {
        self.projections.iter().find(|p| p.name == projection).map(|p| p.target.to_string())
    }

    fn lane_projections(&self, lane: &str) -> Vec<&'static str> {
        let mut names: Vec<_> = self
            .projections
            .iter()
            .filter(|p| p.target.to_string() == lane)
            .map(|p| p.name)
            .collect();
        names.dedup();
        names
    }
}

// ---------------------------------------------------------------------------------------------
// Views
// ---------------------------------------------------------------------------------------------

type ViewApplyFn =
    Box<dyn Fn(&mut Json, &StreamId, &StoredEvent) -> Result<(), KitError> + Send + Sync>;

type CombineFn = Box<dyn Fn(&str, &[Json]) -> Result<Json, KitError> + Send + Sync>;

/// The most relays a view's keys have ([`ViewBuilder::relays`]).
pub const MAX_RELAYS: u32 = 64;
/// The most partitions a split view's keys have ([`ViewBuilder::split`]).
pub const MAX_PARTS: u32 = 64;

/// Registers the aggregates a view reads. See [`ModelBuilder::view`].
pub struct ViewBuilder<V: View> {
    sources: Vec<(&'static str, KeysFn, ViewApplyFn)>,
    keyed_by_source: bool,
    unordered: bool,
    relays: Option<u32>,
    split: Option<(u32, CombineFn)>,
    _marker: PhantomData<fn() -> V>,
}

impl<V: View> ViewBuilder<V> {
    /// Apply each delivery as it arrives: deliveries to the view's keys carry no marks, even
    /// from a command sent after a token that names them, so its keys never park an event to
    /// wait for its causes. Each source is still applied in order.
    pub fn unordered(mut self) -> Self {
        self.unordered = true;
        self
    }

    /// Declare that each key is fed by one source: the event's own stream, whose id is the key
    /// (as [`ViewOf::keys`] defaults to). Backfill then sends each source's history down its own
    /// lane, in order, instead of merging sources at the key. The builder refuses it on a view
    /// that reads more than one aggregate, and a key other than the stream id fails the commit
    /// (500, naming the view).
    pub fn keyed_by_source(mut self) -> Self {
        self.keyed_by_source = true;
        self
    }

    /// Give each key `n` relays, 1 to [`MAX_RELAYS`]: objects that hold its state watchers'
    /// sockets, each up to `GESTA_WATCH_MAX_SOCKETS`. The Worker opens a state watch at one
    /// picked at random, and the key sends each its state after every change. The URL, the
    /// frames and the cursor do not change, and `n` may change in any deploy.
    pub fn relays(mut self, n: u32) -> Self {
        self.relays = Some(n);
        self
    }

    /// Spread each key's writes over `parts` partitions, 2 to [`MAX_PARTS`]. Each source's
    /// events go to one of them, picked by its hash, and the key is read as its partitions'
    /// states [combined](crate::Combine). The view must be [`unordered`](Self::unordered), and is split
    /// from its first deploy with a fixed `parts`: a change of it is refused.
    pub fn split(mut self, parts: u32) -> Self
    where
        V: crate::Combine,
    {
        let combine: CombineFn = Box::new(|key, parts| {
            let states = parts
                .iter()
                .map(|part| decode(format_args!("{} state", V::NAME), part))
                .collect::<Result<Vec<V::State>, _>>()?;
            encode(format_args!("{} state", V::NAME), &V::combine(key, &states))
        });
        self.split = Some((parts, combine));
        self
    }

    /// Fold events of aggregate `A` with `<V as ViewOf<A>>::evolve`.
    pub fn of<A>(mut self) -> Self
    where
        A: Aggregate,
        V: ViewOf<A>,
    {
        let keys: KeysFn =
            Box::new(|source, event| Ok(<V as ViewOf<A>>::keys(&envelope::<A>(source, event)?)));
        let apply: ViewApplyFn = Box::new(|state, source, event| {
            let envelope = envelope::<A>(source, event)?;
            let mut typed: V::State = decode(format_args!("{} state", V::NAME), state)?;
            <V as ViewOf<A>>::evolve(&mut typed, &envelope);
            *state = encode(format_args!("{} state", V::NAME), &typed)?;
            Ok(())
        });
        self.sources.push((A::NAME, keys, apply));
        self
    }
}

struct ViewKit<V: View> {
    sources: BTreeMap<&'static str, ViewApplyFn>,
    combine: Option<CombineFn>,
    _marker: PhantomData<fn() -> V>,
}

impl<V: View> ConsumerKit for ViewKit<V> {
    fn kind(&self) -> ObjectKind {
        ObjectKind::View
    }

    fn name(&self) -> &'static str {
        V::NAME
    }

    fn rev(&self) -> u32 {
        V::REV
    }

    fn sources(&self) -> Vec<&'static str> {
        self.sources.keys().copied().collect()
    }

    fn initial(&self, key: &str) -> Result<Json, KitError> {
        encode(format_args!("{} state", V::NAME), &V::initial(key))
    }

    fn combine(&self, key: &str, parts: &[Json]) -> Result<Json, KitError> {
        match &self.combine {
            Some(combine) => combine(key, parts),
            None => Err(KitError::NotSplit { view: V::NAME.into() }),
        }
    }

    fn apply(
        &self,
        _key: &str,
        state: &mut Json,
        source: &StreamId,
        event: &StoredEvent,
        _marks: &[Mark],
    ) -> Result<Reaction, KitError> {
        let apply =
            self.sources.get(source.aggregate.as_str()).ok_or_else(|| KitError::UnknownSource {
                consumer: V::NAME.into(),
                aggregate: source.aggregate.clone(),
            })?;
        if event.is_dropped() {
            return Ok(Reaction::default());
        }
        apply(state, source, event)?;
        Ok(Reaction::default())
    }
}

// ---------------------------------------------------------------------------------------------
// Policies
// ---------------------------------------------------------------------------------------------

type ReactFn =
    Box<dyn Fn(&StreamId, &StoredEvent, &mut Effects) -> Result<(), KitError> + Send + Sync>;

/// Registers what a policy reads and which commands it may send. See [`ModelBuilder::policy`].
pub struct PolicyBuilder<P: Policy> {
    sources: Vec<(&'static str, KeysFn, ReactFn)>,
    sends: Vec<(&'static str, &'static str)>,
    decides: Vec<&'static str>,
    rewrites: Vec<(&'static str, &'static str)>,
    queues: Vec<&'static str>,
    _marker: PhantomData<fn() -> P>,
}

impl<P: Policy> PolicyBuilder<P> {
    /// React to events of aggregate `A` with `<P as PolicyOf<A>>::react`.
    pub fn of<A>(mut self) -> Self
    where
        A: Aggregate,
        P: PolicyOf<A>,
    {
        let keys: KeysFn =
            Box::new(|source, event| Ok(<P as PolicyOf<A>>::keys(&envelope::<A>(source, event)?)));
        let react: ReactFn = Box::new(|source, event, effects| {
            <P as PolicyOf<A>>::react(&envelope::<A>(source, event)?, effects);
            Ok(())
        });
        self.sources.push((A::NAME, keys, react));
        self
    }

    /// Declare that this policy sends command `C` to aggregate `A`.
    pub fn sends<A, C>(mut self) -> Self
    where
        A: Handles<C>,
        C: Command,
    {
        self.sends.push((A::NAME, C::NAME));
        self
    }

    /// Declare that this policy sends decision `D` ([`Effects::decide`]).
    pub fn decides<D: Decision>(mut self) -> Self {
        self.decides.push(D::NAME);
        self
    }

    /// Declare that this policy rewrites `R::Of`'s instances with `R` ([`Effects::rewrite`]).
    /// The model must register `R` ([`ModelBuilder::rewrite`]).
    pub fn rewrites<R: Rewrite>(mut self) -> Self {
        self.rewrites.push((<R::Of as Aggregate>::NAME, R::NAME));
        self
    }

    /// Declare that this policy deletes `A`'s instances ([`Effects::delete`]). `A` must be
    /// declared `.deletable()`.
    pub fn deletes<A: Aggregate>(mut self) -> Self {
        self.rewrites.push((A::NAME, DELETE_REWRITE));
        self
    }

    /// Declare that this policy enqueues to `queue` (which the Worker must bind; see
    /// [`Model::bindings`]).
    pub fn enqueues<M: 'static>(mut self, queue: Binding<Queue<M>>) -> Self {
        self.queues.push(queue.name());
        self
    }
}

struct PolicyKit<P: Policy> {
    sources: BTreeMap<&'static str, ReactFn>,
    sends: BTreeSet<(&'static str, &'static str)>,
    decides: BTreeSet<&'static str>,
    rewrites: BTreeSet<(&'static str, &'static str)>,
    queues: BTreeSet<&'static str>,
    _marker: PhantomData<fn() -> P>,
}

impl<P: Policy> ConsumerKit for PolicyKit<P> {
    fn kind(&self) -> ObjectKind {
        ObjectKind::Policy
    }

    fn name(&self) -> &'static str {
        P::NAME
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
        _state: &mut Json,
        source: &StreamId,
        event: &StoredEvent,
        marks: &[Mark],
    ) -> Result<Reaction, KitError> {
        let react =
            self.sources.get(source.aggregate.as_str()).ok_or_else(|| KitError::UnknownSource {
                consumer: P::NAME.into(),
                aggregate: source.aggregate.clone(),
            })?;
        if event.is_dropped() {
            return Ok(Reaction::default());
        }
        let mut effects = Effects::default();
        react(source, event, &mut effects)?;
        if let Some(error) = effects.error {
            return Err(error);
        }
        let source_name = source.to_string();
        let seq = event.seq.to_string();
        let mut outgoing = Vec::with_capacity(effects.sends.len());
        for (index, send) in effects.sends.into_iter().enumerate() {
            // Same event redelivered => same command id => the target aggregate dedupes it.
            let command_id =
                reserved_id(&["policy", P::NAME, key, &source_name, &seq, &index.to_string()]);
            outgoing.push(self.command(send, command_id, event, marks)?);
        }
        for (index, decide) in effects.decides.into_iter().enumerate() {
            let index = index.to_string();
            let command_id =
                reserved_id(&["policy", P::NAME, key, &source_name, &seq, "decide", &index]);
            let meta = SendMeta {
                after: String::new(),
                command_id,
                correlation_id: event.meta.correlation_id.clone(),
                context: Context::new(),
                // What the decision records is stamped after the event that caused it.
                hlc: event.meta.stamp(),
                marks: marks.to_vec(),
            };
            outgoing.push(decide.outgoing(P::NAME, &self.decides, meta)?);
        }
        for (index, rewrite) in effects.rewrites.into_iter().enumerate() {
            let index = index.to_string();
            let id = reserved_id(&["policy", P::NAME, key, &source_name, &seq, "rewrite", &index]);
            outgoing.push(rewrite.outgoing(P::NAME, &self.rewrites, id)?);
        }
        let mut timers = Vec::with_capacity(effects.timers.len());
        for timer in effects.timers {
            match timer {
                PendingTimer::Schedule { key: timer, when, send } => {
                    // As for a send, with the timer's key in place of its position: the key
                    // is unique among this policy key's timers.
                    let command_id =
                        reserved_id(&["policy", P::NAME, key, &source_name, &seq, "timer", &timer]);
                    let outgoing = self.command(send, command_id, event, marks)?;
                    timers.push(TimerOp::Schedule(Box::new(Timer { key: timer, when, outgoing })));
                }
                PendingTimer::Cancel(timer) => timers.push(TimerOp::Cancel(timer)),
            }
        }
        for (index, (queue, body)) in effects.enqueues.into_iter().enumerate() {
            if !self.queues.contains(queue) {
                return Err(KitError::UndeclaredEnqueue {
                    policy: P::NAME.into(),
                    queue: queue.into(),
                });
            }
            let id =
                reserved_id(&["enqueue", P::NAME, key, &source_name, &seq, &index.to_string()]);
            outgoing.push(Outgoing {
                target: Target::queue(queue),
                message: Message::Enqueue {
                    id,
                    body,
                    correlation_id: event.meta.correlation_id.clone(),
                },
            });
        }
        // Forgetting is idempotent: a redelivered event forgets again, and nothing changes.
        for subject in effects.forgets {
            outgoing.push(Outgoing {
                target: Address::key(subject.as_str()).into(),
                message: Message::Forget { subject },
            });
        }
        Ok(Reaction { outbox: outgoing, timers, dropped_marks: 0 })
    }
}

impl<P: Policy> PolicyKit<P> {
    /// A command the policy sends (now, or when a timer fires) in reaction to `event`. It
    /// inherits the delivery's `marks`: it follows the event and everything the event followed.
    fn command(
        &self,
        send: crate::domain::PendingSend,
        command_id: String,
        event: &StoredEvent,
        marks: &[Mark],
    ) -> Result<Outgoing, KitError> {
        if !self.sends.contains(&(send.aggregate, send.command)) {
            return Err(KitError::UndeclaredSend {
                policy: P::NAME.into(),
                aggregate: send.aggregate.into(),
                command: send.command.into(),
            });
        }
        Ok(Outgoing {
            target: Address::aggregate(send.aggregate, send.id).into(),
            message: Message::Command {
                command: send.command.to_string(),
                payload: send.payload,
                meta: SendMeta {
                    after: String::new(),
                    command_id,
                    correlation_id: event.meta.correlation_id.clone(),
                    context: Context::new(),
                    // What the command records is stamped after the event that caused it.
                    hlc: event.meta.stamp(),
                    marks: marks.to_vec(),
                },
            },
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Model
// ---------------------------------------------------------------------------------------------

/// Registers the aggregates a projection reads. See [`ModelBuilder::projection`].
pub struct ProjectionBuilder<P: Projection> {
    sources: Vec<(&'static str, ProjectFn)>,
    rewrites: Vec<(&'static str, ProjectRewriteFn)>,
    recalls: Vec<(&'static str, ProjectRecallFn)>,
    unordered: bool,
    _marker: PhantomData<fn() -> P>,
}

impl<P: Projection> ProjectionBuilder<P> {
    /// Apply each event's statements as they arrive: batches for this projection carry no
    /// marks, even from a command sent after a token that names it, so none waits for its
    /// causes in other streams. Each source is still applied in order.
    pub fn unordered(mut self) -> Self {
        self.unordered = true;
        self
    }

    /// Project events of aggregate `A` with `<P as ProjectionOf<A>>::project`.
    pub fn of<A>(mut self) -> Self
    where
        A: Aggregate,
        P: ProjectionOf<A>,
    {
        let project: ProjectFn = Box::new(|source, event| {
            let mut sql = Sql::new(<P::Database as crate::SqlDatabase>::DIALECT);
            <P as ProjectionOf<A>>::project(&envelope::<A>(source, event)?, &mut sql);
            Ok(sql)
        });
        self.sources.push((A::NAME, project));
        self
    }

    /// Fix what this projection made of `A`'s events when an instance of `A` is rewritten or
    /// deleted, with `<P as RewriteOf<A>>::rewrite`. It must also read `A` ([`Self::of`]). The
    /// model refuses a projection of an aggregate that can be rewritten without it.
    pub fn rewrites<A>(mut self) -> Self
    where
        A: Aggregate,
        P: RewriteOf<A>,
    {
        self.rewrites.push((A::NAME, crate::rewrite::project_rewrite::<P, A>()));
        self
    }

    /// Fix what this projection made of events an instance of `A` has since removed
    /// ([`Compaction`]) when the instance is rewritten or deleted, with
    /// `<P as RecallOf<A>>::recall`. It must also read `A` ([`Self::of`]). The model refuses a
    /// projection of an aggregate that can be both compacted and rewritten without it.
    pub fn recalls<A>(mut self) -> Self
    where
        A: Aggregate,
        P: RecallOf<A>,
    {
        self.recalls.push((A::NAME, crate::compaction::project_recall::<P, A>()));
        self
    }
}

/// The most events one call to a handler carries: a lane's rows.
pub const MAX_HANDLER_BATCH: usize = 128;

/// The events one call to a handler carries unless its projection says otherwise.
pub const DEFAULT_HANDLER_BATCH: usize = 100;

/// Registers the aggregates a handler projection reads. See [`ModelBuilder::handler`].
pub struct HandlerBuilder<H: Handler> {
    sources: Vec<&'static str>,
    rewrites: Vec<&'static str>,
    batch: usize,
    _marker: PhantomData<fn() -> H>,
}

impl<H: Handler> HandlerBuilder<H> {
    /// Send the handler events of aggregate `A`. The Worker's handler set must implement
    /// `HandlerOf<A>` for this projection.
    pub fn of<A: Aggregate>(mut self) -> Self {
        self.sources.push(A::NAME);
        self
    }

    /// Tell the handler when an instance of `A` is rewritten or deleted: its `rewrite` hears
    /// each event it was sent that changed, old and new. It must also read `A` ([`Self::of`]).
    /// The model refuses a handler projection of an aggregate that can be rewritten without it.
    pub fn rewrites<A: Aggregate>(mut self) -> Self {
        self.rewrites.push(A::NAME);
        self
    }

    /// The most events one call to the handler carries: 1 to [`MAX_HANDLER_BATCH`], by default
    /// [`DEFAULT_HANDLER_BATCH`].
    pub fn batch(mut self, events: usize) -> Self {
        self.batch = events;
        self
    }
}

/// A handler projection, as the model declares it ([`ModelBuilder::handler`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandlerInfo {
    pub name: String,
    /// The aggregate types it reads.
    pub sources: Vec<String>,
    /// Those whose rewrites it hears.
    pub rewrites: Vec<String>,
    /// The most events one call carries.
    pub batch: usize,
}

struct DecisionReg {
    name: &'static str,
    reads: Vec<&'static str>,
    kit: Arc<dyn DecisionKit>,
}

struct ProjectionReg {
    name: &'static str,
    /// Its lane: `d1:` or `pg:` for a SQL projection, `sink:` for a handler projection.
    target: Target,
    unordered: bool,
    /// What each aggregate's events project to; `None` for a handler projection.
    sources: Vec<(&'static str, Option<ProjectFn>)>,
    rewrites: Vec<(&'static str, Option<ProjectRewriteFn>)>,
    recalls: Vec<(&'static str, ProjectRecallFn)>,
    /// A SQL projection's [`Projection::SETUP`].
    setup: &'static [&'static str],
    /// A handler projection's batch.
    batch: Option<usize>,
}

struct RewriteReg {
    name: &'static str,
    aggregate: &'static str,
    kit: Arc<dyn RewriteKit>,
}

struct CompactionReg {
    name: &'static str,
    aggregate: &'static str,
    kit: Arc<dyn CompactionKit>,
}

type MakeAggregate =
    Box<dyn FnOnce(Vec<Subscription>, Vec<ProjectionSub>) -> Arc<dyn AggregateKit>>;

struct AggregateReg {
    name: &'static str,
    commands: Vec<&'static str>,
    deletable: bool,
    make: MakeAggregate,
}

/// How a view's keys are spread over objects ([`ViewBuilder::relays`], [`ViewBuilder::split`]).
#[derive(Debug, Clone, Copy, Default)]
struct Hot {
    relays: Option<u32>,
    split: Option<u32>,
}

struct ConsumerReg {
    kind: ObjectKind,
    name: &'static str,
    keyed_by_source: bool,
    unordered: bool,
    hot: Hot,
    sources: Vec<(&'static str, KeysFn)>,
    sends: Vec<(&'static str, &'static str)>,
    decides: Vec<&'static str>,
    /// `(aggregate, rewrite)` pairs it sends, a delete's rewrite [`DELETE_REWRITE`].
    rewrites: Vec<(&'static str, &'static str)>,
    kit: Arc<dyn ConsumerKit>,
}

/// Collects aggregates, views and policies; [`ModelBuilder::build`] validates them all at once.
pub struct ModelBuilder {
    name: String,
    class_name: Option<String>,
    binding: Option<String>,
    aggregates: Vec<AggregateReg>,
    consumers: Vec<ConsumerReg>,
    projections: Vec<ProjectionReg>,
    decisions: Vec<DecisionReg>,
    rewrites: Vec<RewriteReg>,
    compactions: Vec<CompactionReg>,
    /// Consumers the model no longer has ([`ModelBuilder::retire`]).
    retired: BTreeSet<String>,
    /// Bindings objects use: (name, kind, what uses it).
    bindings: Vec<(&'static str, BindingKind, String)>,
    archive: Option<&'static str>,
    vault: Option<crate::Vault>,
    errors: Vec<DefinitionError>,
}

impl ModelBuilder {
    /// Archive old history to the blob store bound as `bucket`: objects seal their oldest events
    /// (and views their inbox) into segments there and read them back when needed, so history is
    /// not bounded by an object's storage. Without it, an object that fills its storage budget
    /// refuses writes until it has room.
    pub fn archive(mut self, bucket: Binding<crate::bindings::BlobStore>) -> Self {
        self.archive = Some(bucket.name());
        self.bindings.push((bucket.name(), BindingKind::BlobStore, "the history archive".into()));
        self
    }

    /// Seal values under this vault's root keys ([`crate::Sealed`]). Each secret is a
    /// 32-byte key encoded as base64url. Without a vault, a command carrying a plain sealed value
    /// is refused.
    pub fn vault(mut self, vault: crate::Vault) -> Self {
        for name in
            std::iter::once(vault.root_binding()).chain(vault.older_bindings().iter().copied())
        {
            self.bindings.push((name, BindingKind::Secret, "the vault".into()));
        }
        self.vault = Some(vault);
        self
    }

    /// Override the Durable Object class name (default `{Model}Domain`).
    pub fn class_name(mut self, class_name: impl Into<String>) -> Self {
        self.class_name = Some(class_name.into());
        self
    }

    /// Override the Durable Object namespace binding name (default `DOMAIN`).
    pub fn binding(mut self, binding: impl Into<String>) -> Self {
        self.binding = Some(binding.into());
        self
    }

    pub fn aggregate<A: Aggregate>(
        mut self,
        configure: impl FnOnce(AggregateBuilder<A>) -> AggregateBuilder<A>,
    ) -> Self {
        let builder = configure(AggregateBuilder { commands: Vec::new(), deletable: false });
        let deletable = builder.deletable;
        let mut commands = BTreeMap::new();
        let mut names = Vec::new();
        for (name, handler) in builder.commands {
            if let Err(reason) = check_name(name) {
                self.errors.push(DefinitionError::InvalidCommandName {
                    aggregate: A::NAME.into(),
                    name: name.into(),
                    reason,
                });
            }
            if commands.insert(name, handler).is_some() {
                self.errors.push(DefinitionError::DuplicateCommand {
                    aggregate: A::NAME.into(),
                    command: name.into(),
                });
            } else {
                names.push(name);
            }
        }
        if let Err(error) = round_trip(&A::initial()) {
            self.errors.push(DefinitionError::InitialState {
                kind: ObjectKind::Aggregate,
                name: A::NAME.into(),
                error,
            });
        }
        let (revisions, upcasters) =
            (<A::Event as Event>::revisions(), <A::Event as Event>::upcasters());
        for problem in crate::upcast::check(revisions, upcasters) {
            self.errors.push(DefinitionError::Upcasters { aggregate: A::NAME.into(), problem });
        }
        self.aggregates.push(AggregateReg {
            name: A::NAME,
            commands: names,
            deletable,
            make: Box::new(move |subscriptions, projections| {
                Arc::new(AggregateKitImpl::<A> {
                    commands,
                    subscriptions,
                    projections,
                    deletable,
                    _marker: PhantomData,
                })
            }),
        });
        self
    }

    pub fn view<V: View>(
        mut self,
        configure: impl FnOnce(ViewBuilder<V>) -> ViewBuilder<V>,
    ) -> Self {
        let builder = configure(ViewBuilder {
            sources: Vec::new(),
            keyed_by_source: false,
            unordered: false,
            relays: None,
            split: None,
            _marker: PhantomData,
        });
        let mut problem = |problem: String| {
            self.errors.push(DefinitionError::HotView { view: V::NAME.into(), problem });
        };
        if let Some(n) = builder.relays.filter(|n| !(1..=MAX_RELAYS).contains(n)) {
            problem(format!("has {n} relays (1 to {MAX_RELAYS})"));
        }
        if let Some((parts, combine)) = &builder.split {
            if !(2..=MAX_PARTS).contains(parts) {
                problem(format!("is split into {parts} partitions (2 to {MAX_PARTS})"));
            } else if let Ok(initial) = serde_json::to_value(V::initial("")) {
                // Combining nothing must be nothing: the contract, where it can be checked.
                let count = usize::try_from(*parts).unwrap_or(0);
                match combine("", &vec![initial.clone(); count]) {
                    Ok(state) if state == initial => {}
                    Ok(state) => problem(format!(
                        "combines {parts} initial states into {state}, not the initial {initial}"
                    )),
                    Err(error) => problem(error.to_string()),
                }
            }
            if !builder.unordered {
                problem("is split, so it must be unordered()".into());
            }
            if builder.keyed_by_source {
                problem("is split and keyed by source: each key has one source".into());
            }
        }
        if let Err(error) = round_trip(&V::initial("")) {
            self.errors.push(DefinitionError::InitialState {
                kind: ObjectKind::View,
                name: V::NAME.into(),
                error,
            });
        }
        let mut applies = BTreeMap::new();
        let mut sources = Vec::new();
        for (aggregate, keys, apply) in builder.sources {
            if applies.insert(aggregate, apply).is_some() {
                self.errors.push(DefinitionError::DuplicateSource {
                    kind: ObjectKind::View,
                    name: V::NAME.into(),
                    aggregate: aggregate.into(),
                });
            } else {
                sources.push((aggregate, keys));
            }
        }
        self.consumers.push(ConsumerReg {
            kind: ObjectKind::View,
            name: V::NAME,
            keyed_by_source: builder.keyed_by_source,
            unordered: builder.unordered,
            hot: Hot { relays: builder.relays, split: builder.split.as_ref().map(|(n, _)| *n) },
            sources,
            sends: Vec::new(),
            decides: Vec::new(),
            rewrites: Vec::new(),
            kit: Arc::new(ViewKit::<V> {
                sources: applies,
                combine: builder.split.map(|(_, combine)| combine),
                _marker: PhantomData,
            }),
        });
        self
    }

    pub fn policy<P: Policy>(
        mut self,
        configure: impl FnOnce(PolicyBuilder<P>) -> PolicyBuilder<P>,
    ) -> Self {
        let builder = configure(PolicyBuilder {
            sources: Vec::new(),
            sends: Vec::new(),
            decides: Vec::new(),
            rewrites: Vec::new(),
            queues: Vec::new(),
            _marker: PhantomData,
        });
        for queue in &builder.queues {
            self.bindings.push((queue, BindingKind::Queue, format!("policy {}", P::NAME)));
        }
        let mut reacts = BTreeMap::new();
        let mut sources = Vec::new();
        for (aggregate, keys, react) in builder.sources {
            if reacts.insert(aggregate, react).is_some() {
                self.errors.push(DefinitionError::DuplicateSource {
                    kind: ObjectKind::Policy,
                    name: P::NAME.into(),
                    aggregate: aggregate.into(),
                });
            } else {
                sources.push((aggregate, keys));
            }
        }
        self.consumers.push(ConsumerReg {
            kind: ObjectKind::Policy,
            name: P::NAME,
            keyed_by_source: false,
            unordered: true,
            hot: Hot::default(),
            sources,
            sends: builder.sends.clone(),
            decides: builder.decides.clone(),
            rewrites: builder.rewrites.clone(),
            kit: Arc::new(PolicyKit::<P> {
                sources: reacts,
                sends: builder.sends.into_iter().collect(),
                decides: builder.decides.into_iter().collect(),
                rewrites: builder.rewrites.into_iter().collect(),
                queues: builder.queues.into_iter().collect(),
                _marker: PhantomData,
            }),
        });
        self
    }

    /// Run saga `S` ([`crate::Saga`]): `configure` declares the aggregates it reads
    /// ([`SagaBuilder::of`]) and the commands it sends ([`SagaBuilder::sends`]).
    pub fn saga<S: Saga>(
        mut self,
        configure: impl FnOnce(SagaBuilder<S>) -> SagaBuilder<S>,
    ) -> Self {
        let builder = configure(SagaBuilder::new());
        let mut events = BTreeMap::new();
        let mut sources = Vec::new();
        for (aggregate, keys, on) in builder.sources {
            if events.insert(aggregate, on).is_some() {
                self.errors.push(DefinitionError::DuplicateSource {
                    kind: ObjectKind::Saga,
                    name: S::NAME.into(),
                    aggregate: aggregate.into(),
                });
            } else {
                sources.push((aggregate, keys));
            }
        }
        let mut sends = Vec::new();
        let mut outcomes = BTreeMap::new();
        for (aggregate, command, outcome) in builder.sends {
            sends.push((aggregate, command));
            outcomes.insert(command.to_string(), outcome);
        }
        // A decision's outcome is heard by its command's handler, as a send's is.
        let mut decides = Vec::new();
        for (decision, command, outcome) in builder.decides {
            decides.push(decision);
            outcomes.insert(command.to_string(), outcome);
        }
        let mut rewrites = Vec::new();
        for (aggregate, rewrite, outcome) in builder.rewrites {
            rewrites.push((aggregate, rewrite));
            outcomes.insert(crate::outcome_name(aggregate, rewrite), outcome);
        }
        self.consumers.push(ConsumerReg {
            kind: ObjectKind::Saga,
            name: S::NAME,
            keyed_by_source: false,
            unordered: true,
            hot: Hot::default(),
            sources,
            sends: sends.clone(),
            decides: decides.clone(),
            rewrites: rewrites.clone(),
            kit: Arc::new(SagaKit::<S> {
                sources: events,
                sends: sends.into_iter().collect(),
                decides: decides.into_iter().collect(),
                rewrites: rewrites.into_iter().collect(),
                outcomes,
                _marker: PhantomData,
            }),
        });
        self
    }

    /// Keep projection `P` in its database ([`Projection::DATABASE`], which the Worker must bind).
    pub fn projection<P: Projection>(
        mut self,
        configure: impl FnOnce(ProjectionBuilder<P>) -> ProjectionBuilder<P>,
    ) -> Self {
        let builder = configure(ProjectionBuilder {
            sources: Vec::new(),
            rewrites: Vec::new(),
            recalls: Vec::new(),
            unordered: false,
            _marker: PhantomData,
        });
        let database = P::DATABASE;
        let dialect = <P::Database as crate::SqlDatabase>::DIALECT;
        if database.kind() != BindingKind::Sql(dialect) {
            self.errors.push(DefinitionError::Projection {
                name: P::NAME.into(),
                problem: format!(
                    "binding {database} is a {}, but the projection uses {dialect:?} SQL",
                    database.kind()
                ),
            });
        }
        self.bindings.push((database.name(), database.kind(), format!("projection {}", P::NAME)));
        self.projections.push(ProjectionReg {
            name: P::NAME,
            target: Target::Binding { kind: database.kind(), name: database.name().into() },
            sources: builder.sources.into_iter().map(|(a, f)| (a, Some(f))).collect(),
            rewrites: builder.rewrites.into_iter().map(|(a, f)| (a, Some(f))).collect(),
            recalls: builder.recalls,
            unordered: builder.unordered,
            setup: P::SETUP,
            batch: None,
        });
        self
    }

    /// Keep handler projection `H` in a store the Worker writes to ([`Handler`]): each event of
    /// the aggregates `configure` names goes down lane `sink:{H::NAME}` to the Worker's handler.
    pub fn handler<H: Handler>(
        mut self,
        configure: impl FnOnce(HandlerBuilder<H>) -> HandlerBuilder<H>,
    ) -> Self {
        let builder = configure(HandlerBuilder {
            sources: Vec::new(),
            rewrites: Vec::new(),
            batch: DEFAULT_HANDLER_BATCH,
            _marker: PhantomData,
        });
        self.projections.push(ProjectionReg {
            name: H::NAME,
            target: Target::Sink(H::NAME.into()),
            sources: builder.sources.into_iter().map(|a| (a, None)).collect(),
            rewrites: builder.rewrites.into_iter().map(|a| (a, None)).collect(),
            recalls: Vec::new(),
            unordered: true,
            setup: &[],
            batch: Some(builder.batch),
        });
        self
    }

    /// Register rewrite `R` ([`Rewrite`]), which changes stored events of `R::Of`. Every
    /// projection of `R::Of` must then declare a rewrite handler ([`ProjectionBuilder::rewrites`]).
    pub fn rewrite<R: Rewrite>(mut self) -> Self {
        self.rewrites.push(RewriteReg {
            name: R::NAME,
            aggregate: <R::Of as Aggregate>::NAME,
            kit: Arc::new(RewriteKitImpl::<R>::new()),
        });
        self
    }

    /// Register compaction `C` ([`Compaction`]), which replaces the history of an instance of
    /// `C::Of` with events that rebuild its state. The platform must be given a keeper for the
    /// removed events. If `C::Of` can also be rewritten or deleted, every SQL projection of it
    /// must declare a recall handler ([`ProjectionBuilder::recalls`]).
    pub fn compaction<C: Compaction>(
        mut self,
        configure: impl FnOnce(CompactionBuilder<C>) -> CompactionBuilder<C>,
    ) -> Self {
        self.compactions.push(CompactionReg {
            name: C::NAME,
            aggregate: <C::Of as Aggregate>::NAME,
            kit: Arc::new(CompactionKitImpl::<C>::new(configure(CompactionBuilder::new()))),
        });
        self
    }

    /// Forget a view or projection the model no longer has: `view:Name` or `projection:Name`.
    /// Every instance that fed it keeps its place in that instance's history, so a rollback loses
    /// nothing, and a compaction removes no event while it does. Retiring the target drops the
    /// place, at each instance's next commit, for good: do not give its name to another consumer.
    /// What is still on its way to the target is dropped, as are the reports instances owe its
    /// backfill, which otherwise wait for a build that declares it.
    ///
    /// A rewrite or delete is refused while a consumer the model neither has nor retired may hold
    /// copies of the instance's events. Once it is retired, they pass over it: delete the copies it
    /// stored yourself.
    pub fn retire(mut self, target: impl Into<String>) -> Self {
        self.retired.insert(target.into());
        self
    }

    /// Validate everything and wire subscriptions into aggregates. Returns every problem found:
    /// those found while registering, then the model's, the aggregates' and the consumers', in order.
    /// Register decision `D`, which reads and records on instances of the aggregates `configure`
    /// declares ([`DecisionBuilder::reads`]).
    pub fn decision<D: Decision>(
        mut self,
        configure: impl FnOnce(DecisionBuilder<D>) -> DecisionBuilder<D>,
    ) -> Self {
        let builder = configure(DecisionBuilder::new());
        let reads = builder.reads.iter().map(|(name, _)| *name).collect();
        self.decisions.push(DecisionReg {
            name: D::NAME,
            reads,
            kit: Arc::new(DecisionKitImpl::new(builder)),
        });
        self
    }

    pub fn build(mut self) -> Result<Model, Vec<DefinitionError>> {
        let mut errors = std::mem::take(&mut self.errors);
        self.check_model(&mut errors);
        let catalogue = self.check_aggregates(&mut errors);
        self.check_consumers(&catalogue, &mut errors);
        self.check_projections(&catalogue, &mut errors);
        self.check_decisions(&catalogue, &mut errors);
        self.check_rewrites(&catalogue, &mut errors);
        self.check_compactions(&catalogue, &mut errors);
        self.check_retired(&mut errors);
        let bindings = self.check_bindings(&mut errors);
        if errors.is_empty() { Ok(self.assemble(bindings)) } else { Err(errors) }
    }

    /// Check binding names and that each name is used for one kind of resource; merge the uses.
    fn check_bindings(&self, errors: &mut Vec<DefinitionError>) -> Vec<RequiredBinding> {
        let mut merged: BTreeMap<&str, RequiredBinding> = BTreeMap::new();
        for (name, kind, used_by) in &self.bindings {
            let valid = match *name {
                "GESTA_TOKEN_KEY" | "GESTA_TOKEN_OLDER" => Err("reserved for consistency tokens"),
                _ => check_binding_name(name),
            };
            if let Err(reason) = valid {
                errors.push(DefinitionError::InvalidBindingName {
                    name: (*name).into(),
                    used_by: used_by.clone(),
                    reason,
                });
            }
            let entry = merged.entry(name).or_insert_with(|| RequiredBinding {
                name: (*name).into(),
                kind: *kind,
                used_by: Vec::new(),
            });
            if entry.kind != *kind {
                errors.push(DefinitionError::BindingKindConflict {
                    name: (*name).into(),
                    first: entry.kind,
                    second: *kind,
                });
            }
            if !entry.used_by.contains(used_by) {
                entry.used_by.push(used_by.clone());
            }
        }
        merged.into_values().collect()
    }

    /// Model-level settings. The name prefixes a JavaScript class name, so it has stricter rules
    /// than aggregate, view and policy names.
    fn check_model(&self, errors: &mut Vec<DefinitionError>) {
        if let Err(reason) = check_model_name(&self.name) {
            errors.push(DefinitionError::InvalidModelName { name: self.name.clone(), reason });
        }
    }

    /// Check each decision's name, that it is registered once, and that it reads aggregates the
    /// model hosts.
    fn check_decisions(&self, catalogue: &Catalogue, errors: &mut Vec<DefinitionError>) {
        let mut seen = BTreeSet::new();
        for reg in &self.decisions {
            if let Err(reason) = check_name(reg.name) {
                errors.push(DefinitionError::InvalidDecisionName { name: reg.name.into(), reason });
            }
            if !seen.insert(reg.name) {
                errors.push(DefinitionError::DuplicateDecision { decision: reg.name.into() });
            }
            if reg.reads.is_empty() {
                errors.push(DefinitionError::NoReads { decision: reg.name.into() });
            }
            for aggregate in &reg.reads {
                if !catalogue.has(aggregate) {
                    errors.push(DefinitionError::UnknownRead {
                        decision: reg.name.into(),
                        aggregate: (*aggregate).into(),
                    });
                }
            }
        }
    }

    /// Check each rewrite's name, that it is registered once, and that it rewrites an aggregate
    /// the model hosts.
    fn check_rewrites(&self, catalogue: &Catalogue, errors: &mut Vec<DefinitionError>) {
        let mut seen = BTreeSet::new();
        for reg in &self.rewrites {
            if let Err(reason) = check_name(reg.name) {
                errors.push(DefinitionError::InvalidRewriteName { name: reg.name.into(), reason });
            }
            if !seen.insert(reg.name) {
                errors.push(DefinitionError::DuplicateRewrite { rewrite: reg.name.into() });
            }
            if !catalogue.has(reg.aggregate) {
                errors.push(DefinitionError::UnknownRewriteAggregate {
                    rewrite: reg.name.into(),
                    aggregate: reg.aggregate.into(),
                });
            }
        }
    }

    /// Check each compaction's name and threshold, that it is registered once and alone for its
    /// aggregate, and that it compacts an aggregate the model hosts.
    fn check_compactions(&self, catalogue: &Catalogue, errors: &mut Vec<DefinitionError>) {
        let (mut names, mut aggregates) = (BTreeSet::new(), BTreeSet::new());
        for reg in &self.compactions {
            let mut problem = |problem: String| {
                errors.push(DefinitionError::Compaction { name: reg.name.into(), problem });
            };
            if let Err(reason) = check_name(reg.name) {
                problem(format!("invalid name: {reason}"));
            }
            if !names.insert(reg.name) {
                problem("is registered twice".into());
            }
            if !aggregates.insert(reg.aggregate) {
                problem(format!("{} already has a compaction", reg.aggregate));
            }
            if !catalogue.has(reg.aggregate) {
                problem(format!(
                    "compacts {}, which is not registered in the model",
                    reg.aggregate
                ));
            }
            if reg.kit.after_events() == Some(0) {
                problem("compacts after 0 events (at least 1)".into());
            }
        }
    }

    /// Check that each retired target names a consumer, and one the model no longer has.
    fn check_retired(&self, errors: &mut Vec<DefinitionError>) {
        for target in &self.retired {
            let view = target.strip_prefix("view:");
            let projection = target.strip_prefix("projection:");
            let problem = match view.or(projection) {
                Some(name) if check_name(name).is_ok() => {
                    let views = self.consumers.iter().filter(|reg| reg.kind == ObjectKind::View);
                    let declared = match view {
                        Some(name) => views.map(|reg| reg.name).any(|n| n == name),
                        None => self.projections.iter().any(|reg| reg.name == name),
                    };
                    declared.then_some("the model still declares it")
                }
                _ => Some("name a consumer as view:Name or projection:Name"),
            };
            if let Some(problem) = problem {
                errors.push(DefinitionError::Retire { target: target.clone(), problem });
            }
        }
    }

    /// The aggregates whose history can change after it is stored: those a rewrite rewrites, and
    /// those declared deletable.
    fn rewritable(&self) -> BTreeSet<&'static str> {
        let rewritten = self.rewrites.iter().map(|reg| reg.aggregate);
        let deletable = self.aggregates.iter().filter(|reg| reg.deletable).map(|reg| reg.name);
        rewritten.chain(deletable).collect()
    }

    /// Check each aggregate's name, that it handles something and that it is registered once.
    /// Returns the catalogue of commands that consumers are checked against.
    fn check_aggregates(&self, errors: &mut Vec<DefinitionError>) -> Catalogue {
        let mut catalogue = Catalogue::default();
        for reg in &self.aggregates {
            let (kind, name) = (ObjectKind::Aggregate, reg.name);
            if let Err(reason) = check_name(name) {
                errors.push(DefinitionError::InvalidName { kind, name: name.into(), reason });
            }
            if !catalogue.register(name, &reg.commands) {
                errors.push(DefinitionError::Duplicate { kind, name: name.into() });
            }
            if reg.commands.is_empty() {
                errors.push(DefinitionError::NoCommands { aggregate: name.into() });
            }
        }
        catalogue
    }

    /// Check each view's and policy's name, that it is registered once, that it reads something,
    /// and that everything it reads and sends exists in the catalogue.
    fn check_consumers(&self, catalogue: &Catalogue, errors: &mut Vec<DefinitionError>) {
        let mut seen = BTreeSet::new();
        for reg in &self.consumers {
            let (kind, name) = (reg.kind, reg.name);
            if let Err(reason) = check_name(name) {
                errors.push(DefinitionError::InvalidName { kind, name: name.into(), reason });
            }
            if !seen.insert((kind, name)) {
                errors.push(DefinitionError::Duplicate { kind, name: name.into() });
            }
            if reg.sources.is_empty() {
                errors.push(DefinitionError::NoSources { kind, name: name.into() });
            }
            if reg.keyed_by_source && reg.sources.len() > 1 {
                errors.push(DefinitionError::KeyedBySource {
                    view: name.into(),
                    aggregates: reg
                        .sources
                        .iter()
                        .map(|(aggregate, _)| aggregate.to_string())
                        .collect(),
                });
            }
            for &(aggregate, _) in &reg.sources {
                if !catalogue.has(aggregate) {
                    errors.push(DefinitionError::UnknownAggregate {
                        kind,
                        name: name.into(),
                        aggregate: aggregate.into(),
                    });
                }
            }
            for &(aggregate, command) in &reg.sends {
                if !catalogue.handles(aggregate, command) {
                    errors.push(DefinitionError::UnknownSend {
                        policy: name.into(),
                        aggregate: aggregate.into(),
                        command: command.into(),
                    });
                }
            }
            for &decision in &reg.decides {
                if !self.decisions.iter().any(|reg| reg.name == decision) {
                    errors.push(DefinitionError::UnknownDecision {
                        kind,
                        name: name.into(),
                        decision: decision.into(),
                    });
                }
            }
            for &(aggregate, rewrite) in &reg.rewrites {
                let (name, aggregate_name) = (name.into(), aggregate.into());
                if rewrite == DELETE_REWRITE {
                    let deletable =
                        self.aggregates.iter().any(|reg| reg.name == aggregate && reg.deletable);
                    if !deletable {
                        errors.push(DefinitionError::NotDeletable {
                            kind,
                            name,
                            aggregate: aggregate_name,
                        });
                    }
                } else if !self
                    .rewrites
                    .iter()
                    .any(|reg| reg.name == rewrite && reg.aggregate == aggregate)
                {
                    errors.push(DefinitionError::UnknownSentRewrite {
                        kind,
                        name,
                        aggregate: aggregate_name,
                        rewrite: rewrite.into(),
                    });
                }
            }
        }
    }

    fn check_projections(&self, catalogue: &Catalogue, errors: &mut Vec<DefinitionError>) {
        let rewritable = self.rewritable();
        let compacted: BTreeSet<_> = self.compactions.iter().map(|reg| reg.aggregate).collect();
        let mut seen = BTreeSet::new();
        for reg in &self.projections {
            let mut problem = |problem: String| {
                errors.push(DefinitionError::Projection { name: reg.name.into(), problem });
            };
            if let Err(reason) = check_name(reg.name) {
                problem(format!("invalid name: {reason}"));
            }
            if !seen.insert(reg.name) {
                problem("is registered twice".into());
            }
            if reg.sources.is_empty() {
                problem("reads no aggregates".into());
            }
            let mut sources = BTreeSet::new();
            for &(aggregate, _) in &reg.sources {
                if !sources.insert(aggregate) {
                    problem(format!("reads {aggregate} twice"));
                }
                if !catalogue.has(aggregate) {
                    problem(format!("reads {aggregate}, which is not registered in the model"));
                }
            }
            let mut rewrites = BTreeSet::new();
            for &(aggregate, _) in &reg.rewrites {
                if !rewrites.insert(aggregate) {
                    problem(format!("rewrites {aggregate} twice"));
                }
                if !sources.contains(aggregate) {
                    problem(format!("rewrites {aggregate}, which it does not read (add .of())"));
                }
            }
            for aggregate in sources.intersection(&rewritable) {
                if !rewrites.contains(aggregate) {
                    problem(match reg.batch {
                        None => format!(
                            "reads {aggregate}, which can be rewritten, without a rewrite handler \
                             (implement RewriteOf<{aggregate}> and add .rewrites::<{aggregate}>())"
                        ),
                        Some(_) => format!(
                            "reads {aggregate}, which can be rewritten, without a rewrite handler \
                             (handle rewrites in its HandlerOf<{aggregate}> and add \
                             .rewrites::<{aggregate}>())"
                        ),
                    });
                }
            }
            let mut recalls = BTreeSet::new();
            for &(aggregate, _) in &reg.recalls {
                if !recalls.insert(aggregate) {
                    problem(format!("recalls {aggregate} twice"));
                }
                if !sources.contains(aggregate) {
                    problem(format!("recalls {aggregate}, which it does not read (add .of())"));
                }
            }
            // A handler projection's recall handler is the platform's to check: it supplies them.
            let recalled = sources.iter().filter(|a| rewritable.contains(*a));
            for aggregate in recalled.filter(|a| compacted.contains(*a)) {
                if reg.batch.is_none() && !recalls.contains(aggregate) {
                    problem(format!(
                        "reads {aggregate}, which can be compacted and rewritten, without a \
                         recall handler (implement RecallOf<{aggregate}> and add \
                         .recalls::<{aggregate}>())"
                    ));
                }
            }
            if let Some(batch) = reg.batch.filter(|n| !(1..=MAX_HANDLER_BATCH).contains(n)) {
                problem(format!("batches {batch} events (1 to {MAX_HANDLER_BATCH})"));
            }
        }
    }

    /// Build the model from registrations already validated: hand every aggregate the consumers
    /// subscribed to it (fan-out is computed at commit time), and file consumers by kind.
    fn assemble(self, bindings: Vec<RequiredBinding>) -> Model {
        let mut subscriptions: BTreeMap<&'static str, Vec<Subscription>> = BTreeMap::new();
        let mut views = BTreeMap::new();
        let mut hot = BTreeMap::new();
        let mut policies = BTreeMap::new();
        let mut sagas = BTreeMap::new();
        for reg in self.consumers {
            for (aggregate, keys) in reg.sources {
                let subscription = Subscription {
                    kind: reg.kind,
                    name: reg.name,
                    keys,
                    keyed_by_source: reg.keyed_by_source,
                    unordered: reg.unordered,
                    split: reg.hot.split,
                };
                subscriptions.entry(aggregate).or_default().push(subscription);
            }
            match reg.kind {
                ObjectKind::View => {
                    hot.insert(reg.name, reg.hot);
                    views.insert(reg.name, reg.kit)
                }
                ObjectKind::Policy => policies.insert(reg.name, reg.kit),
                ObjectKind::Saga => sagas.insert(reg.name, reg.kit),
                ObjectKind::Aggregate
                | ObjectKind::Directory
                | ObjectKind::Run
                | ObjectKind::Key
                | ObjectKind::Projection
                | ObjectKind::Part
                | ObjectKind::Relay => None,
            };
        }
        let mut projecting: BTreeMap<&'static str, Vec<ProjectionSub>> = BTreeMap::new();
        let mut projections = Vec::new();
        let mut handlers = BTreeMap::new();
        let mut setups: BTreeMap<String, Vec<&'static str>> = BTreeMap::new();
        for reg in self.projections {
            projections.push(reg.name);
            if let Some(batch) = reg.batch {
                let info = HandlerInfo {
                    name: reg.name.into(),
                    sources: reg.sources.iter().map(|(a, _)| a.to_string()).collect(),
                    rewrites: reg.rewrites.iter().map(|(a, _)| a.to_string()).collect(),
                    batch,
                };
                handlers.insert(reg.name, info);
            }
            if let Target::Binding { name, .. } = &reg.target {
                let setup = setups.entry(name.clone()).or_default();
                for statement in reg.setup {
                    if !setup.contains(statement) {
                        setup.push(statement);
                    }
                }
            }
            let mut rewrites: BTreeMap<&'static str, ProjectRewriteFn> =
                reg.rewrites.into_iter().filter_map(|(a, f)| Some((a, f?))).collect();
            let mut recalls: BTreeMap<&'static str, ProjectRecallFn> =
                reg.recalls.into_iter().collect();
            for (aggregate, project) in reg.sources {
                let sub = ProjectionSub {
                    name: reg.name,
                    target: reg.target.clone(),
                    project,
                    rewrite: rewrites.remove(aggregate),
                    recall: recalls.remove(aggregate),
                    unordered: reg.unordered,
                };
                projecting.entry(aggregate).or_default().push(sub);
            }
        }
        projections.sort_unstable();
        let aggregates = self
            .aggregates
            .into_iter()
            .map(|reg| {
                let subscribers = subscriptions.remove(reg.name).unwrap_or_default();
                let projections = projecting.remove(reg.name).unwrap_or_default();
                (reg.name, (reg.make)(subscribers, projections))
            })
            .collect();

        let class_name = self.class_name.unwrap_or_else(|| format!("{}Domain", self.name));
        Model {
            name: self.name,
            class_name,
            binding: self.binding.unwrap_or_else(|| DEFAULT_BINDING.to_string()),
            aggregates,
            views,
            hot,
            policies,
            sagas,
            projections,
            handlers,
            setups,
            decisions: self.decisions.into_iter().map(|reg| (reg.name, reg.kit)).collect(),
            rewrites: self.rewrites.into_iter().map(|reg| (reg.name, reg.kit)).collect(),
            compactions: self.compactions.into_iter().map(|reg| (reg.aggregate, reg.kit)).collect(),
            retired: self.retired,
            bindings,
            archive: self.archive.map(str::to_string),
            vault: self.vault,
        }
    }
}

/// The commands each registered aggregate handles: what consumers' sources and sends are checked
/// against.
#[derive(Default)]
struct Catalogue(BTreeMap<&'static str, BTreeSet<&'static str>>);

impl Catalogue {
    /// Record an aggregate's commands. Returns false if it was already registered (the later
    /// registration replaces the earlier one).
    fn register(&mut self, aggregate: &'static str, commands: &[&'static str]) -> bool {
        self.0.insert(aggregate, commands.iter().copied().collect()).is_none()
    }

    fn has(&self, aggregate: &str) -> bool {
        self.0.contains_key(aggregate)
    }

    fn handles(&self, aggregate: &str, command: &str) -> bool {
        self.0.get(aggregate).is_some_and(|commands| commands.contains(command))
    }
}

/// A validated domain model: the single source of truth shared by every host and by the IaC layer.
pub struct Model {
    name: String,
    class_name: String,
    binding: String,
    aggregates: BTreeMap<&'static str, Arc<dyn AggregateKit>>,
    views: BTreeMap<&'static str, Arc<dyn ConsumerKit>>,
    /// Each view's relays and partitions.
    hot: BTreeMap<&'static str, Hot>,
    policies: BTreeMap<&'static str, Arc<dyn ConsumerKit>>,
    sagas: BTreeMap<&'static str, Arc<dyn ConsumerKit>>,
    projections: Vec<&'static str>,
    handlers: BTreeMap<&'static str, HandlerInfo>,
    /// Each database's [`Projection::SETUP`] statements, by binding.
    setups: BTreeMap<String, Vec<&'static str>>,
    decisions: BTreeMap<&'static str, Arc<dyn DecisionKit>>,
    rewrites: BTreeMap<&'static str, Arc<dyn RewriteKit>>,
    /// Each aggregate's compaction, by the aggregate's name.
    compactions: BTreeMap<&'static str, Arc<dyn CompactionKit>>,
    retired: BTreeSet<String>,
    bindings: Vec<RequiredBinding>,
    archive: Option<String>,
    vault: Option<crate::Vault>,
}

impl Model {
    pub fn builder(name: impl Into<String>) -> ModelBuilder {
        ModelBuilder {
            name: name.into(),
            class_name: None,
            binding: None,
            aggregates: Vec::new(),
            consumers: Vec::new(),
            projections: Vec::new(),
            decisions: Vec::new(),
            rewrites: Vec::new(),
            compactions: Vec::new(),
            retired: BTreeSet::new(),
            bindings: Vec::new(),
            archive: None,
            vault: None,
            errors: Vec::new(),
        }
    }

    /// The blob store binding old history is archived to, if any ([`ModelBuilder::archive`]).
    pub fn archive(&self) -> Option<&str> {
        self.archive.as_deref()
    }

    /// The vault sealed values use, if any ([`ModelBuilder::vault`]).
    pub fn vault(&self) -> Option<&crate::Vault> {
        self.vault.as_ref()
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Name of the multiplexed Durable Object class hosting every object of this model.
    pub fn class_name(&self) -> &str {
        &self.class_name
    }

    /// Durable Object namespace binding name the Worker uses to reach the class.
    pub fn binding(&self) -> &str {
        &self.binding
    }

    /// Decision `name`, if the model has it ([`ModelBuilder::decision`]).
    pub fn decision(&self, name: &str) -> Option<&dyn DecisionKit> {
        self.decisions.get(name).map(|kit| kit.as_ref())
    }

    pub fn aggregate(&self, name: &str) -> Option<&dyn AggregateKit> {
        self.aggregates.get(name).map(|kit| kit.as_ref())
    }

    /// Rewrite `name`, if the model has it ([`ModelBuilder::rewrite`]).
    pub fn rewrite(&self, name: &str) -> Option<&dyn RewriteKit> {
        self.rewrites.get(name).map(|kit| kit.as_ref())
    }

    /// Whether aggregate `aggregate` can be rewritten with `rewrite`: a rewrite of it the model
    /// has, or [`crate::DELETE_REWRITE`] when it is `.deletable()`. Fronts answer `404` to any
    /// other, before the instance is reached.
    pub fn can_rewrite(&self, aggregate: &str, rewrite: &str) -> bool {
        match rewrite {
            crate::DELETE_REWRITE => self.aggregate(aggregate).is_some_and(|kit| kit.deletable()),
            name => self.rewrite(name).is_some_and(|kit| kit.aggregate() == aggregate),
        }
    }

    /// The rewrites the model has, by name.
    pub fn rewrites(&self) -> Vec<&'static str> {
        self.rewrites.keys().copied().collect()
    }

    /// Aggregate `aggregate`'s compaction, if it has one ([`ModelBuilder::compaction`]).
    pub fn compaction(&self, aggregate: &str) -> Option<&dyn CompactionKit> {
        self.compactions.get(aggregate).map(|kit| kit.as_ref())
    }

    /// Whether an instance of `aggregate` can be compacted. Fronts answer `404` to any other,
    /// before the instance is reached.
    pub fn can_compact(&self, aggregate: &str) -> bool {
        self.compactions.contains_key(aggregate)
    }

    /// Whether an instance of `aggregate` can be both compacted and rewritten (or deleted): a
    /// rewrite then recalls the copies of events it has removed from whoever holds them, and a
    /// projection of it needs a recall handler ([`crate::RecallOf`]).
    pub fn recalls(&self, aggregate: &str) -> bool {
        self.can_compact(aggregate)
            && (self.can_rewrite(aggregate, crate::DELETE_REWRITE)
                || self.rewrites.values().any(|kit| kit.aggregate() == aggregate))
    }

    /// Every compaction, by its aggregate's name.
    pub fn compactions(&self) -> impl Iterator<Item = &dyn CompactionKit> {
        self.compactions.values().map(|kit| kit.as_ref())
    }

    /// Whether `target` (`view:Name` or `projection:Name`) was retired
    /// ([`ModelBuilder::retire`]).
    pub fn retired(&self, target: &str) -> bool {
        self.retired.contains(target)
    }

    /// What rewrite `name` makes of `event` of instance `id`, as stored: `None` to keep it, or
    /// the row to store in its place, a dropped event or a replacement at its kind's current
    /// revision (its sealed values still plain). A replacement that reaches other view keys than
    /// the event fails with [`KitError::RewriteMovesEvent`].
    pub fn rewrite_event(
        &self,
        name: &str,
        id: &str,
        input: &Json,
        event: &StoredEvent,
    ) -> Result<Option<StoredEvent>, KitError> {
        let rewrite =
            self.rewrite(name).ok_or_else(|| KitError::UnknownRewrite { rewrite: name.into() })?;
        let Some(new) = rewrite.rewrite(input, event)? else {
            return Ok(None);
        };
        if !new.is_dropped() {
            let aggregate = self
                .aggregate(rewrite.aggregate())
                .ok_or_else(|| KitError::UnknownRewrite { rewrite: name.into() })?;
            let (from, to) = (aggregate.view_keys(id, event)?, aggregate.view_keys(id, &new)?);
            if from != to {
                return Err(KitError::RewriteMovesEvent {
                    rewrite: name.into(),
                    stream: StreamId::new(rewrite.aggregate(), id).to_string(),
                    seq: event.seq,
                    from,
                    to,
                });
            }
        }
        Ok(Some(new))
    }

    /// How many partitions each key of view `view` has, if it is [split](ViewBuilder::split).
    pub fn split(&self, view: &str) -> Option<u32> {
        self.hot.get(view)?.split
    }

    /// How many relays each key of view `view` has ([`ViewBuilder::relays`]).
    pub fn relays(&self, view: &str) -> Option<u32> {
        self.hot.get(view)?.relays
    }

    /// The relay a state watch of view key `key` opens at, `pick` being any number. None for a
    /// view without relays, and for a key too long to have one: it holds its watchers itself.
    pub fn relay_of(&self, key: &Address, pick: u32) -> Option<Address> {
        let relays = self.relays(&key.name).filter(|_| key.kind == ObjectKind::View)?;
        let relay = Address::relay(key.name.as_str(), pick.checked_rem(relays)?, &key.key);
        self.check_object_name(&relay).is_ok().then_some(relay)
    }

    /// The view, policy or saga that objects of `kind` named `name` run. A partition runs its
    /// view.
    pub fn consumer(&self, kind: ObjectKind, name: &str) -> Option<&dyn ConsumerKit> {
        match kind {
            ObjectKind::View | ObjectKind::Part => self.views.get(name),
            ObjectKind::Policy => self.policies.get(name),
            ObjectKind::Saga => self.sagas.get(name),
            ObjectKind::Aggregate
            | ObjectKind::Directory
            | ObjectKind::Run
            | ObjectKind::Key
            | ObjectKind::Projection
            | ObjectKind::Relay => None,
        }
        .map(|kit| kit.as_ref())
    }

    /// Whether `address` names something this model hosts: an aggregate, a consumer, an
    /// aggregate type's directory node, the run of a view or projection, a run of one of its
    /// rewrites, or a partition or relay of a view key.
    pub fn contains(&self, address: &Address) -> bool {
        match address.kind {
            ObjectKind::Aggregate | ObjectKind::Directory => {
                self.aggregates.contains_key(address.name.as_str())
            }
            ObjectKind::Run => {
                address.run_target().is_some_and(|target| match crate::rewrite_of_target(&target) {
                    Some((rewrite, run)) => {
                        self.rewrite(rewrite).is_some() && crate::check_run(run).is_ok()
                    }
                    None => self.plan(&target).is_some(),
                })
            }
            ObjectKind::Key => {
                self.vault.is_some()
                    && address.name == "s"
                    && crate::sealed::check_subject(&address.key).is_ok()
            }
            ObjectKind::Projection => {
                address.key == "status" && self.projections.iter().any(|p| *p == address.name)
            }
            ObjectKind::Part => {
                let parts = self.split(&address.name);
                parts.zip(address.serves()).is_some_and(|(parts, (part, _))| part < parts)
            }
            // Whatever the view declares now: a relay it no longer has keeps its sockets until
            // their maximum age.
            ObjectKind::Relay => {
                self.views.contains_key(address.name.as_str())
                    && address.serves().is_some_and(|(relay, _)| relay < MAX_RELAYS)
            }
            kind => self.consumer(kind, &address.name).is_some(),
        }
    }

    /// What backfilling route target `target` (`view:Name` or `projection:Name`) involves: its
    /// path and the aggregate types that feed it. `None` if no aggregate routes to it.
    pub fn plan(&self, target: &str) -> Option<Plan> {
        let mut plan: Option<Plan> = None;
        for (name, kit) in &self.aggregates {
            let Some(route) = kit.routes().into_iter().find(|r| r.target == target) else {
                continue;
            };
            let plan = plan.get_or_insert_with(|| Plan {
                target: route.target.clone(),
                path: route.path,
                aggregates: Vec::new(),
                input: Json::Null,
                input_print: None,
            });
            plan.aggregates.push((*name).to_string());
        }
        plan
    }

    /// What rewrite run `run` of rewrite `rewrite` walks: the directory of the aggregate type it
    /// rewrites, carrying `input` to every instance. `Ok(None)` if the model has no such rewrite:
    /// a delete ([`crate::DELETE_REWRITE`]) is never a run. Refused with [`KitError::BadRun`]
    /// for a name outside 1 to 64 of `[a-z0-9-]`, and a decode error for input the rewrite
    /// cannot read.
    pub fn rewrite_plan(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<Option<Plan>, KitError> {
        let Some(kit) = self.rewrite(rewrite) else { return Ok(None) };
        crate::rewrite::check_run(run)?;
        kit.check_input(input)?;
        Ok(Some(Plan {
            target: crate::rewrite_target(rewrite, run),
            path: Path::Stream,
            aggregates: vec![kit.aggregate().to_string()],
            input: input.clone(),
            input_print: None,
        }))
    }

    /// Whether route target `target` (`view:Name` or `projection:Name`) is applied in causal
    /// order: its deliveries carry marks, and a view key parks what arrives before its causes.
    pub fn ordered(&self, target: &str) -> bool {
        self.aggregates
            .values()
            .any(|kit| kit.routes().into_iter().any(|r| r.target == target && r.ordered))
    }

    pub fn object_name(&self, address: &Address) -> String {
        address.object_name(&self.name)
    }

    /// Refuses `address` if its object name in this model is over
    /// [`crate::MAX_OBJECT_NAME_LEN`] bytes ([`Address::check_object_name`]).
    pub fn check_object_name(&self, address: &Address) -> Result<(), crate::ObjectNameTooLong> {
        address.check_object_name(&self.name)
    }

    pub fn parse_object_name(&self, object_name: &str) -> Option<Address> {
        Address::parse(&self.name, object_name).filter(|a| self.contains(a))
    }

    /// How an outbox names `target`: an object's name, or `queue:`, `d1:` or `pg:` for a binding
    /// (object names start with the model name and a `.`, so the two cannot collide).
    pub fn target_name(&self, target: &Target) -> String {
        match target {
            Target::Object(address) => self.object_name(address),
            Target::Binding { .. } | Target::Sink(_) | Target::Keeper(_) => target.to_string(),
        }
    }

    /// The target an outbox row names, if this model has it.
    pub fn parse_target(&self, text: &str) -> Option<Target> {
        if let Some(projection) = text.strip_prefix("sink:") {
            return self.handlers.contains_key(projection).then(|| Target::Sink(projection.into()));
        }
        if let Some(name) = text.strip_prefix("keeper:") {
            let declared = self.compactions.values().any(|kit| kit.name() == name);
            return declared.then(|| Target::Keeper(name.into()));
        }
        for kind in [
            BindingKind::Queue,
            BindingKind::Sql(Dialect::Sqlite),
            BindingKind::Sql(Dialect::Postgres),
        ] {
            if let Some(name) = text.strip_prefix(kind.lane_tag()).and_then(|r| r.strip_prefix(':'))
            {
                return self
                    .bindings
                    .iter()
                    .any(|b| b.kind == kind && b.name == name)
                    .then(|| Target::Binding { kind, name: name.into() });
            }
        }
        self.parse_object_name(text).map(Target::Object)
    }

    /// What the infrastructure layer needs to know to deploy this model.
    pub fn manifest(&self) -> Manifest {
        let mut bindings = self.bindings.clone();
        let position = bindings.partition_point(|b| b.name.as_str() < "GESTA_TOKEN_KEY");
        bindings.insert(
            position,
            RequiredBinding {
                name: "GESTA_TOKEN_KEY".into(),
                kind: BindingKind::Secret,
                used_by: vec!["consistency tokens".into()],
            },
        );
        Manifest {
            model: self.name.clone(),
            class_name: self.class_name.clone(),
            binding: self.binding.clone(),
            wire_rev: WIRE_REV,
            aggregates: self
                .aggregates
                .values()
                .map(|kit| AggregateInfo {
                    name: kit.name().to_string(),
                    state_rev: kit.state_rev(),
                    commands: kit.commands().into_iter().map(str::to_string).collect(),
                })
                .collect(),
            views: self.views.keys().map(|n| n.to_string()).collect(),
            policies: self.policies.keys().map(|n| n.to_string()).collect(),
            projections: self.projections.iter().map(|n| n.to_string()).collect(),
            bindings,
            vault: self.vault.as_ref().map(|vault| VaultManifest {
                root: vault.root_binding().to_string(),
                older: vault.older_bindings().iter().map(|name| name.to_string()).collect(),
            }),
        }
    }

    /// The bindings this model's objects use (databases projections write to, queues policies
    /// enqueue to), by name.
    pub fn bindings(&self) -> &[RequiredBinding] {
        &self.bindings
    }

    /// Handler projection `name`, if the model declares it ([`ModelBuilder::handler`]).
    pub fn handler(&self, name: &str) -> Option<&HandlerInfo> {
        self.handlers.get(name)
    }

    /// The name of every projection, SQL and handler alike.
    pub fn projections(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.projections.iter().copied()
    }

    /// Every handler projection, by name.
    pub fn handlers(&self) -> impl Iterator<Item = &HandlerInfo> {
        self.handlers.values()
    }

    /// The [`Projection::SETUP`] statements of every projection writing to database `binding`,
    /// in the order they were registered, each once.
    pub fn setup(&self, binding: &str) -> &[&'static str] {
        self.setups.get(binding).map_or(&[], Vec::as_slice)
    }
}

impl fmt::Debug for Model {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Model")
            .field("name", &self.name)
            .field("class_name", &self.class_name)
            .field("aggregates", &self.aggregates.keys().collect::<Vec<_>>())
            .field("views", &self.views.keys().collect::<Vec<_>>())
            .field("policies", &self.policies.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// Deployment-relevant facts about a model, consumed by the IaC layer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub model: String,
    pub class_name: String,
    pub binding: String,
    pub wire_rev: u32,
    pub aggregates: Vec<AggregateInfo>,
    pub views: Vec<String>,
    pub policies: Vec<String>,
    #[serde(default)]
    pub projections: Vec<String>,
    /// Bindings the Worker must have, by name.
    #[serde(default)]
    pub bindings: Vec<RequiredBinding>,
    /// The model's vault ([`ModelBuilder::vault`]), if it seals values. Its bindings are also in
    /// `bindings`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vault: Option<VaultManifest>,
}

/// A vault's bindings, by name: the root that wraps every new data key, and older roots that
/// only unwrap. Infrastructure keeps an older root bound while any key it wrapped remains.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VaultManifest {
    pub root: String,
    #[serde(default)]
    pub older: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AggregateInfo {
    pub name: String,
    pub state_rev: u32,
    pub commands: Vec<String>,
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use super::*;

    struct Counter;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(tag = "type")]
    enum CounterEvent {
        Added { n: u32 },
    }

    impl Event for CounterEvent {
        fn kind(&self) -> &'static str {
            "Added"
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Add {
        n: u32,
    }

    impl Command for Add {
        const NAME: &'static str = "Add";
        type Reply = u32;
        type Rejection = String;
    }

    impl Aggregate for Counter {
        const NAME: &'static str = "Counter";
        type State = u32;
        type Event = CounterEvent;

        fn initial() -> u32 {
            0
        }

        fn evolve(state: &mut u32, event: &CounterEvent) {
            let CounterEvent::Added { n } = event;
            *state += n;
        }
    }

    impl Handles<Add> for Counter {
        fn decide(_: &u32, cmd: &Add, _: &Cx<'_>) -> Result<Vec<CounterEvent>, String> {
            if cmd.n == 0 { Err("zero".into()) } else { Ok(vec![CounterEvent::Added { n: cmd.n }]) }
        }

        fn reply(state: &u32, _: &[CounterEvent]) -> u32 {
            *state
        }
    }

    struct Total;

    impl View for Total {
        const NAME: &'static str = "Total";
        type State = u32;

        fn initial(_: &str) -> u32 {
            0
        }
    }

    impl ViewOf<Counter> for Total {
        fn keys(_: &Envelope<CounterEvent>) -> Keys {
            Keys::one("all")
        }

        fn evolve(state: &mut u32, e: &Envelope<CounterEvent>) {
            let CounterEvent::Added { n } = e.event;
            *state += n;
        }
    }

    struct Echo;

    impl Policy for Echo {
        const NAME: &'static str = "Echo";
    }

    impl PolicyOf<Counter> for Echo {
        fn react(e: &Envelope<CounterEvent>, fx: &mut Effects) {
            if e.stream.id != "echo" {
                fx.send::<Counter, Add>("echo", Add { n: 1 });
            }
        }
    }

    fn meta(id: &str) -> SendMeta {
        SendMeta { command_id: id.into(), correlation_id: id.into(), ..SendMeta::default() }
    }

    fn model() -> Model {
        Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .view::<Total>(|v| v.of::<Counter>())
            .policy::<Echo>(|p| p.of::<Counter>().sends::<Counter, Add>())
            .build()
            .unwrap()
    }

    #[test]
    fn handle_decides_evolves_replies_and_fans_out() {
        let model = model();
        let kit = model.aggregate("Counter").unwrap();
        let payload = json!({"n": 3});
        let handled = kit
            .handle(HandleInput {
                id: "c-1",
                state: None,
                version: 0,
                command: "Add",
                payload: &payload,
                meta: &meta("cmd-1"),
                now: 42,
                hlc: 9_000,
            })
            .unwrap();
        let Handled::Accepted(commit) = handled else { panic!("expected accept") };
        assert_eq!(commit.version, 1);
        assert_eq!(commit.state, json!(3));
        assert_eq!(commit.reply, json!(3));
        assert_eq!(commit.events[0].seq, 1);
        assert_eq!(commit.events[0].meta.at, 42);
        assert_eq!(commit.events[0].meta.hlc, 9_000);
        let targets: Vec<String> = commit.outbox.iter().map(|o| o.target.to_string()).collect();
        assert_eq!(targets, vec!["view:Total/all", "policy:Echo/c-1"]);
    }

    /// The counter's own total, one key per counter.
    struct Own;

    impl View for Own {
        const NAME: &'static str = "Own";
        type State = u32;

        fn initial(_: &str) -> u32 {
            0
        }
    }

    impl ViewOf<Counter> for Own {
        fn evolve(state: &mut u32, e: &Envelope<CounterEvent>) {
            let CounterEvent::Added { n } = e.event;
            *state += n;
        }
    }

    /// Claims to be keyed by source, but keys by parity.
    struct Parity;

    impl View for Parity {
        const NAME: &'static str = "Parity";
        type State = u32;

        fn initial(_: &str) -> u32 {
            0
        }
    }

    impl ViewOf<Counter> for Parity {
        fn keys(e: &Envelope<CounterEvent>) -> Keys {
            let CounterEvent::Added { n } = e.event;
            Keys::one(if n % 2 == 0 { "even" } else { "odd" })
        }

        fn evolve(state: &mut u32, _: &Envelope<CounterEvent>) {
            *state += 1;
        }
    }

    /// One total, kept by partitions.
    struct Sum;

    impl View for Sum {
        const NAME: &'static str = "Sum";
        type State = u32;

        fn initial(_: &str) -> u32 {
            0
        }
    }

    impl ViewOf<Counter> for Sum {
        fn keys(_: &Envelope<CounterEvent>) -> Keys {
            Keys::one("all")
        }

        fn evolve(state: &mut u32, e: &Envelope<CounterEvent>) {
            let CounterEvent::Added { n } = e.event;
            *state += n;
        }
    }

    impl crate::Combine for Sum {
        fn combine(_: &str, parts: &[u32]) -> u32 {
            parts.iter().sum()
        }
    }

    /// Combines how many partitions there are, not what they hold.
    struct Parts;

    impl View for Parts {
        const NAME: &'static str = "Parts";
        type State = usize;

        fn initial(_: &str) -> usize {
            0
        }
    }

    impl ViewOf<Counter> for Parts {
        fn evolve(state: &mut usize, _: &Envelope<CounterEvent>) {
            *state += 1;
        }
    }

    impl crate::Combine for Parts {
        fn combine(_: &str, parts: &[usize]) -> usize {
            parts.len()
        }
    }

    struct Tally;

    impl Projection for Tally {
        const NAME: &'static str = "Tally";
        type Database = crate::bindings::Sqlite;
        const DATABASE: Binding<crate::bindings::Sqlite> = Binding::new("DB");
    }

    impl ProjectionOf<Counter> for Tally {
        fn project(e: &Envelope<CounterEvent>, sql: &mut Sql) {
            let CounterEvent::Added { n } = e.event;
            sql.exec("INSERT INTO tally (n) VALUES (?1)", [i64::from(n).into()]);
        }
    }

    fn add(kit: &dyn AggregateKit, id: &str, n: u32) -> Result<Commit, KitError> {
        let payload = json!({ "n": n });
        let handled = kit.handle(HandleInput {
            id,
            state: None,
            version: 0,
            command: "Add",
            payload: &payload,
            meta: &meta("cmd"),
            now: 42,
            hlc: 9_000,
        })?;
        let Handled::Accepted(commit) = handled else { panic!("expected accept") };
        Ok(commit)
    }

    #[test]
    fn routes_name_each_view_and_projection_and_route_as_the_commit_did() {
        let model = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .view::<Total>(|v| v.of::<Counter>())
            .view::<Own>(|v| v.of::<Counter>().keyed_by_source())
            .policy::<Echo>(|p| p.of::<Counter>().sends::<Counter, Add>())
            .projection::<Tally>(|p| p.of::<Counter>())
            .build()
            .unwrap();
        let kit = model.aggregate("Counter").unwrap();
        let routes: Vec<(String, Path, Option<Target>)> =
            kit.routes().into_iter().map(|r| (r.target, r.path, r.lane)).collect();
        assert_eq!(
            routes,
            vec![
                ("view:Total".into(), Path::Merge, None),
                ("view:Own".into(), Path::Stream, None),
                ("projection:Tally".into(), Path::Stream, Some(Target::d1("DB"))),
            ]
        );
        // Each route gets from `route` exactly the deliveries the commit staged for it; the
        // policy's belong to no route.
        let commit = add(kit, "c-1", 3).unwrap();
        let event = commit.events.first().unwrap();
        for (target, _, _) in &routes {
            let staged: Vec<&Outgoing> =
                commit.outbox.iter().filter(|o| o.route().as_ref() == Some(target)).collect();
            let routed = kit.route(target, "c-1", event).unwrap();
            assert_eq!(routed.iter().collect::<Vec<_>>(), staged, "{target}");
            assert_eq!(routed.len(), 1, "{target}");
        }
        let unrouted: Vec<String> = commit
            .outbox
            .iter()
            .filter(|o| o.route().is_none())
            .map(|o| o.target.to_string())
            .collect();
        assert_eq!(unrouted, vec!["policy:Echo/c-1"]);
        assert!(kit.route("view:Nope", "c-1", event).unwrap().is_empty());
    }

    const PG: Binding<crate::bindings::Postgres> = Binding::new("PG");

    /// A projection into Postgres, whose integers need not fit a JavaScript number.
    struct PgTally;

    impl Projection for PgTally {
        const NAME: &'static str = "PgTally";
        type Database = crate::bindings::Postgres;
        const DATABASE: Binding<crate::bindings::Postgres> = PG;
        const SETUP: &'static [&'static str] =
            &["CREATE TABLE IF NOT EXISTS tally (n BIGINT NOT NULL)"];
    }

    impl ProjectionOf<Counter> for PgTally {
        fn project(e: &Envelope<CounterEvent>, sql: &mut Sql) {
            let CounterEvent::Added { n } = e.event;
            sql.exec("INSERT INTO tally (n) VALUES ($1)", [(i64::from(n) << 54).into()]);
        }
    }

    struct Feed;

    impl Handler for Feed {
        const NAME: &'static str = "Feed";
    }

    #[test]
    fn a_postgres_projection_takes_a_pg_lane_and_a_handler_projection_a_sink_lane() {
        let model = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .projection::<PgTally>(|p| p.of::<Counter>())
            .handler::<Feed>(|h| h.of::<Counter>().batch(10))
            .build()
            .unwrap();
        let kit = model.aggregate("Counter").unwrap();
        let pg = Target::Binding { kind: BindingKind::Sql(Dialect::Postgres), name: "PG".into() };
        let sink = Target::Sink("Feed".into());
        let routes: Vec<(String, Path, Option<Target>, bool)> =
            kit.routes().into_iter().map(|r| (r.target, r.path, r.lane, r.ordered)).collect();
        assert_eq!(
            routes,
            vec![
                ("projection:PgTally".into(), Path::Stream, Some(pg.clone()), true),
                ("projection:Feed".into(), Path::Stream, Some(sink.clone()), false),
            ]
        );
        let commit = add(kit, "c-1", 3).unwrap();
        let event = commit.events.first().unwrap().clone();
        let source = StreamId::new("Counter", "c-1");
        assert_eq!(
            commit.outbox,
            vec![
                Outgoing {
                    target: pg.clone(),
                    message: Message::Project {
                        projection: "PgTally".into(),
                        source: source.clone(),
                        seq: 1,
                        statements: vec![crate::Statement::new(
                            "INSERT INTO tally (n) VALUES ($1)",
                            [(3i64 << 54).into()]
                        )],
                        marks: Vec::new(),
                        rewritten: Vec::new(),
                    },
                },
                Outgoing {
                    target: sink.clone(),
                    message: Message::Sink {
                        projection: "Feed".into(),
                        source,
                        event: event.clone()
                    },
                },
            ]
        );
        for out in &commit.outbox {
            let route = out.route().unwrap();
            assert_eq!(kit.route(&route, "c-1", &event).unwrap(), vec![out.clone()], "{route}");
        }
        assert_eq!(
            (model.target_name(&pg), model.target_name(&sink)),
            ("pg:PG".into(), "sink:Feed".into())
        );
        assert_eq!(model.parse_target("pg:PG"), Some(pg));
        assert_eq!(model.parse_target("sink:Feed"), Some(sink));
        assert_eq!((model.parse_target("pg:DB"), model.parse_target("sink:Nope")), (None, None));
        assert_eq!(
            model.bindings(),
            [RequiredBinding {
                name: "PG".into(),
                kind: BindingKind::Sql(Dialect::Postgres),
                used_by: vec!["projection PgTally".into()],
            }]
        );
        assert_eq!(model.setup("PG"), ["CREATE TABLE IF NOT EXISTS tally (n BIGINT NOT NULL)"]);
        assert!(model.setup("DB").is_empty());
        let feed = model.handler("Feed").unwrap();
        assert_eq!((feed.sources.as_slice(), feed.batch), (["Counter".to_string()].as_slice(), 10));
        assert!(model.handler("PgTally").is_none());
        assert_eq!(kit.handlers(), ["Feed"]);
        assert_eq!(model.manifest().projections, ["Feed", "PgTally"]);
        assert_eq!(model.plan("projection:Feed").map(|plan| plan.path), Some(Path::Stream));
    }

    struct Clash;

    impl Handler for Clash {
        const NAME: &'static str = "Tally";
    }

    struct Idle;

    impl Handler for Idle {
        const NAME: &'static str = "Idle";
    }

    struct Bulk;

    impl Handler for Bulk {
        const NAME: &'static str = "Bulk";
    }

    #[test]
    fn a_handler_projection_reads_something_alone_under_its_name_and_hears_rewrites() {
        let errors = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .aggregate::<Other>(|a| a.handles::<Add>().deletable())
            .projection::<Tally>(|p| p.of::<Counter>())
            .handler::<Clash>(|h| h.of::<Counter>())
            .handler::<Feed>(|h| h.of::<Other>().batch(0))
            .handler::<Idle>(|h| h.rewrites::<Counter>())
            .handler::<Bulk>(|h| h.of::<Counter>().batch(129))
            .build()
            .unwrap_err();
        let problem = |name: &str, problem: &str| DefinitionError::Projection {
            name: name.into(),
            problem: problem.into(),
        };
        assert_eq!(
            errors,
            vec![
                problem("Tally", "is registered twice"),
                problem(
                    "Feed",
                    "reads Other, which can be rewritten, without a rewrite handler (handle \
                     rewrites in its HandlerOf<Other> and add .rewrites::<Other>())"
                ),
                problem("Feed", "batches 0 events (1 to 128)"),
                problem("Idle", "reads no aggregates"),
                problem("Idle", "rewrites Counter, which it does not read (add .of())"),
                problem("Bulk", "batches 129 events (1 to 128)"),
            ]
        );
        assert!(
            Model::builder("Test")
                .aggregate::<Counter>(|a| a.handles::<Add>().deletable())
                .handler::<Feed>(|h| h.of::<Counter>().rewrites::<Counter>())
                .build()
                .is_ok_and(|model| model.handler("Feed").is_some_and(|feed| feed.batch == 100))
        );
    }

    #[test]
    fn a_plan_names_every_aggregate_feeding_a_target_and_the_model_hosts_its_run() {
        let model = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .aggregate::<Other>(|a| a.handles::<Add>())
            .view::<Own>(|v| v.of::<Counter>().of::<Other>())
            .projection::<Tally>(|p| p.of::<Counter>())
            .build()
            .unwrap();
        let merged = model.plan("view:Own").unwrap();
        assert_eq!(
            (merged.path, merged.aggregates),
            (Path::Merge, vec!["Counter".into(), "Other".into()])
        );
        let stream = model.plan("projection:Tally").unwrap();
        assert_eq!((stream.path, stream.aggregates), (Path::Stream, vec!["Counter".into()]));
        assert!(model.plan("view:Nope").is_none());

        let run = |target| Address::run(target).unwrap();
        assert!(model.contains(&run("view:Own")));
        assert!(!model.contains(&run("view:Nope")));
        assert!(model.contains(&Address::directory("Other", "3f")));
        assert!(!model.contains(&Address::directory("Nope", "")));
        assert_eq!(model.object_name(&run("projection:Tally")), "Test.run:projection/Tally");
    }

    #[test]
    fn a_split_view_routes_each_source_to_one_partition() {
        let model = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .view::<Sum>(|v| v.of::<Counter>().unordered().split(4).relays(2))
            .build()
            .unwrap();
        let kit = model.aggregate("Counter").unwrap();
        let event = StoredEvent {
            seq: 1,
            kind: "Added".into(),
            rev: 1,
            payload: json!({ "type": "Added", "n": 2 }),
            meta: EventMeta {
                command_id: "x".into(),
                correlation_id: "corr".into(),
                at: 0,
                hlc: 77,
                decision: None,
            },
        };
        let mut reached = BTreeSet::new();
        for id in 0..40 {
            let id = format!("c-{id}");
            let routed = kit.route("view:Sum", &id, &event).unwrap();
            let [out] = routed.as_slice() else { panic!("{routed:?}") };
            let part = crate::directory::partition_of(&StreamId::new("Counter", &id), 4);
            assert_eq!(out.target.object(), Some(&Address::part("Sum", part, "all")));
            assert_eq!(out.route().as_deref(), Some("view:Sum"));
            assert_eq!(kit.view_keys(&id, &event).unwrap(), [format!("part:Sum/{part}/all")]);
            reached.insert(part);
        }
        assert_eq!(reached.len(), 4);
        let key = Address::view("Sum", "all");
        assert_eq!(model.split("Sum"), Some(4));
        assert_eq!(model.relay_of(&key, 5), Some(Address::relay("Sum", 1, "all")));
        assert_eq!(model.relay_of(&Address::view("Sum", "k".repeat(1_012)), 5), None);
        for (address, hosted) in [
            (Address::part("Sum", 3, "all"), true),
            (Address::part("Sum", 4, "all"), false),
            (Address::part("Other", 0, "all"), false),
            (Address::relay("Sum", 63, "all"), true),
            (Address::relay("Sum", 64, "all"), false),
            (key, true),
        ] {
            assert_eq!(model.contains(&address), hosted, "{address}");
        }
        let view = model.consumer(ObjectKind::Part, "Sum").unwrap();
        assert_eq!(view.combine("all", &[json!(1), json!(2)]).unwrap(), json!(3));
    }

    #[test]
    fn a_split_view_is_checked_as_it_is_declared() {
        let problems = |configure: fn(ViewBuilder<Sum>) -> ViewBuilder<Sum>| {
            let built = Model::builder("Test")
                .aggregate::<Counter>(|a| a.handles::<Add>())
                .view::<Sum>(|v| configure(v.of::<Counter>()))
                .build();
            built.err().unwrap_or_default().iter().map(ToString::to_string).collect::<Vec<_>>()
        };
        assert_eq!(problems(|v| v.unordered().split(2).relays(64)), Vec::<String>::new());
        assert_eq!(problems(|v| v.split(2)), ["view Sum: is split, so it must be unordered()"]);
        assert_eq!(
            problems(|v| v.unordered().keyed_by_source().split(65).relays(0)),
            [
                "view Sum: has 0 relays (1 to 64)",
                "view Sum: is split into 65 partitions (2 to 64)",
                "view Sum: is split and keyed by source: each key has one source",
            ]
        );
        let built = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .view::<Parts>(|v| v.of::<Counter>().unordered().split(2))
            .build();
        assert_eq!(
            built.err().unwrap_or_default().iter().map(ToString::to_string).collect::<Vec<_>>(),
            ["view Parts: combines 2 initial states into 2, not the initial 0"],
        );
    }

    #[test]
    fn a_view_keyed_by_source_reads_one_aggregate_and_keys_by_stream() {
        let errors = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .aggregate::<Other>(|a| a.handles::<Add>())
            .view::<Own>(|v| v.of::<Counter>().of::<Other>().keyed_by_source())
            .build()
            .unwrap_err();
        assert_eq!(
            errors,
            vec![DefinitionError::KeyedBySource {
                view: "Own".into(),
                aggregates: vec!["Counter".into(), "Other".into()],
            }]
        );
        let model = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .view::<Parity>(|v| v.of::<Counter>().keyed_by_source())
            .build()
            .unwrap();
        let error = add(model.aggregate("Counter").unwrap(), "c-1", 3).unwrap_err();
        assert_eq!(
            error,
            KitError::KeyedBySource {
                view: "Parity".into(),
                stream: "Counter/c-1".into(),
                key: "odd".into()
            }
        );
    }

    /// A second aggregate with the counter's events.
    struct Other;

    impl Aggregate for Other {
        const NAME: &'static str = "Other";
        type State = u32;
        type Event = CounterEvent;

        fn initial() -> u32 {
            0
        }

        fn evolve(state: &mut u32, event: &CounterEvent) {
            Counter::evolve(state, event);
        }
    }

    impl Handles<Add> for Other {
        fn decide(_: &u32, cmd: &Add, cx: &Cx<'_>) -> Result<Vec<CounterEvent>, String> {
            <Counter as Handles<Add>>::decide(&0, cmd, cx)
        }

        fn reply(state: &u32, _: &[CounterEvent]) -> u32 {
            *state
        }
    }

    impl ViewOf<Other> for Own {
        fn evolve(state: &mut u32, e: &Envelope<CounterEvent>) {
            let CounterEvent::Added { n } = e.event;
            *state += n;
        }
    }

    #[test]
    fn rejections_write_nothing() {
        let model = model();
        let payload = json!({"n": 0});
        let handled = model
            .aggregate("Counter")
            .unwrap()
            .handle(HandleInput {
                id: "c-1",
                state: Some(&json!(5)),
                version: 5,
                command: "Add",
                payload: &payload,
                meta: &meta("cmd-2"),
                now: 0,
                hlc: 1,
            })
            .unwrap();
        assert_eq!(handled, Handled::Rejected { rejection: json!("zero") });
    }

    #[test]
    fn policy_command_ids_are_deterministic_per_event() {
        let model = model();
        let policy = model.consumer(ObjectKind::Policy, "Echo").unwrap();
        let source = StreamId::new("Counter", "c-1");
        let event = StoredEvent {
            seq: 7,
            kind: "Added".into(),
            rev: 1,
            payload: json!({"type": "Added", "n": 2}),
            meta: EventMeta {
                command_id: "x".into(),
                correlation_id: "corr".into(),
                at: 0,
                hlc: 77,
                decision: None,
            },
        };
        let first = policy.apply("c-1", &mut Json::Null, &source, &event, &[]).unwrap();
        let again = policy.apply("c-1", &mut Json::Null, &source, &event, &[]).unwrap();
        assert_eq!(first, again);
        let Message::Command { meta, .. } = &first.outbox[0].message else {
            panic!("expected command")
        };
        assert_eq!(meta.correlation_id, "corr");
        // What the command records is stamped after the event that caused it.
        assert_eq!(meta.hlc, 77);
        assert_eq!(first.outbox[0].target, Address::aggregate("Counter", "echo").into());
        // Policy ids live in a namespace callers cannot use, so a caller cannot pre-empt one.
        assert!(meta.command_id.starts_with(crate::RESERVED_ID_PREFIX), "{}", meta.command_id);
        assert_eq!(crate::check_command_id(&meta.command_id), Err(crate::CommandIdError::Reserved));
    }

    struct Alarm;

    impl Policy for Alarm {
        const NAME: &'static str = "Alarm";
    }

    const ALERTS: Binding<Queue<u64>> = Binding::new("ALERTS");
    const OTHER: Binding<Queue<u64>> = Binding::new("OTHER");

    impl PolicyOf<Counter> for Alarm {
        fn react(e: &Envelope<CounterEvent>, fx: &mut Effects) {
            let CounterEvent::Added { n } = e.event;
            fx.enqueue(ALERTS, &u64::from(n));
            if n > 5 {
                fx.enqueue(OTHER, &0);
            }
        }
    }

    #[test]
    fn policies_enqueue_to_declared_queues_with_stable_ids() {
        let model = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .policy::<Alarm>(|p| p.of::<Counter>().enqueues(ALERTS))
            .build()
            .unwrap();
        assert_eq!(
            model.bindings(),
            [RequiredBinding {
                name: "ALERTS".into(),
                kind: BindingKind::Queue,
                used_by: vec!["policy Alarm".into()],
            }]
        );
        let policy = model.consumer(ObjectKind::Policy, "Alarm").unwrap();
        let source = StreamId::new("Counter", "c-1");
        let event = |n: u32| StoredEvent {
            seq: 3,
            kind: "Added".into(),
            rev: 1,
            payload: json!({"type": "Added", "n": n}),
            meta: EventMeta {
                command_id: "x".into(),
                correlation_id: "corr".into(),
                at: 0,
                hlc: 77,
                decision: None,
            },
        };
        let first = policy.apply("c-1", &mut Json::Null, &source, &event(2), &[]).unwrap();
        assert_eq!(first, policy.apply("c-1", &mut Json::Null, &source, &event(2), &[]).unwrap());
        assert_eq!(first.outbox[0].target, Target::queue("ALERTS"));
        assert_eq!(model.target_name(&first.outbox[0].target), "queue:ALERTS");
        assert_eq!(model.parse_target("queue:ALERTS"), Some(Target::queue("ALERTS")));
        assert_eq!(model.parse_target("queue:NOPE"), None, "only bindings the model declares");
        let Message::Enqueue { id, body, correlation_id } = &first.outbox[0].message else {
            panic!("expected a queue message")
        };
        assert!(id.starts_with(crate::RESERVED_ID_PREFIX));
        assert_eq!((body, correlation_id.as_str()), (&json!(2), "corr"));

        // Enqueuing to a queue the policy did not declare fails the delivery.
        let error = policy.apply("c-1", &mut Json::Null, &source, &event(9), &[]).unwrap_err();
        assert_eq!(
            error,
            KitError::UndeclaredEnqueue { policy: "Alarm".into(), queue: "OTHER".into() }
        );
    }

    #[test]
    fn bindings_need_valid_names_and_one_kind() {
        const BAD: Binding<Queue<u64>> = Binding::new("no-dashes");
        let errors = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .policy::<Alarm>(|p| p.of::<Counter>().enqueues(ALERTS).enqueues(BAD))
            .build()
            .unwrap_err();
        assert!(
            errors.iter().any(|e| matches!(e, DefinitionError::InvalidBindingName { name, .. } if name == "no-dashes")),
            "{errors:?}"
        );
    }

    #[test]
    fn manifest_and_lanes_keep_their_wire_revision_one_names() {
        let model = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .policy::<Alarm>(|p| p.of::<Counter>().enqueues(ALERTS))
            .projection::<Tally>(|p| p.of::<Counter>())
            .projection::<PgTally>(|p| p.of::<Counter>())
            .archive(Binding::new("ARCHIVE"))
            .vault(crate::Vault::root(Binding::new("ROOT")).older([Binding::new("OLD")]))
            .build()
            .unwrap();
        let wire = json!({
            "model": "Test", "class_name": "TestDomain", "binding": "DOMAIN", "wire_rev": 1,
            "aggregates": [{"name":"Counter", "state_rev":1, "commands":["Add"]}],
            "views": [], "policies": ["Alarm"], "projections": ["PgTally", "Tally"],
            "bindings": [
                {"name":"ALERTS", "kind":"queue", "used_by":["policy Alarm"]},
                {"name":"ARCHIVE", "kind":"r2", "used_by":["the history archive"]},
                {"name":"DB", "kind":"d1", "used_by":["projection Tally"]},
                {"name":"GESTA_TOKEN_KEY", "kind":"store_secret", "used_by":["consistency tokens"]},
                {"name":"OLD", "kind":"store_secret", "used_by":["the vault"]},
                {"name":"PG", "kind":"hyperdrive", "used_by":["projection PgTally"]},
                {"name":"ROOT", "kind":"store_secret", "used_by":["the vault"]}
            ],
            "vault": {"root":"ROOT", "older":["OLD"]}
        });
        let manifest = model.manifest();
        assert_eq!(serde_json::to_value(&manifest).unwrap(), wire);
        assert_eq!(serde_json::from_value::<Manifest>(wire).unwrap(), manifest);
        for (lane, target) in [
            ("queue:ALERTS", Target::queue("ALERTS")),
            ("d1:DB", Target::d1("DB")),
            ("pg:PG", Target::pg("PG")),
        ] {
            assert_eq!(target.to_string(), lane);
            assert_eq!(model.target_name(&target), lane);
            assert_eq!(model.parse_target(lane), Some(target));
        }
        for invalid in ["pg:DB", "d1:PG", "hyperdrive:PG", "r2:ARCHIVE", "store_secret:ROOT"] {
            assert_eq!(model.parse_target(invalid), None);
        }
    }

    #[test]
    fn conflicting_database_dialects_and_inconsistent_markers_fail_at_registration() {
        struct Inconsistent;
        impl crate::bindings::Kind for Inconsistent {
            const KIND: BindingKind = BindingKind::Sql(Dialect::Postgres);
        }
        impl crate::SqlDatabase for Inconsistent {
            const DIALECT: Dialect = Dialect::Sqlite;
        }
        struct Broken;
        impl Projection for Broken {
            const NAME: &'static str = "Broken";
            type Database = Inconsistent;
            const DATABASE: Binding<Inconsistent> = Binding::new("DB");
        }
        impl ProjectionOf<Counter> for Broken {
            fn project(_: &Envelope<CounterEvent>, sql: &mut Sql) {
                sql.exec("SELECT ?1", [1.into()]);
            }
        }
        let errors = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .projection::<Tally>(|p| p.of::<Counter>())
            .projection::<Broken>(|p| p.of::<Counter>())
            .build()
            .unwrap_err();
        assert!(errors.iter().any(|error| matches!(error,
            DefinitionError::Projection { name, problem }
                if name == "Broken" && problem.contains("DB") && problem.contains("Sqlite"))));
        assert!(errors.contains(&DefinitionError::BindingKindConflict {
            name: "DB".into(),
            first: BindingKind::Sql(Dialect::Sqlite),
            second: BindingKind::Sql(Dialect::Postgres),
        }));
    }

    #[test]
    fn signing_bindings_are_independent_of_the_vault() {
        use crate::{Vault, bindings::Secret};
        let manifest = model().manifest();
        assert!(manifest.bindings.iter().any(
            |binding| binding.kind == BindingKind::Secret && binding.name == "GESTA_TOKEN_KEY"
        ));
        for name in ["GESTA_TOKEN_KEY", "GESTA_TOKEN_OLDER"] {
            let errors = Model::builder("Test")
                .aggregate::<Counter>(|a| a.handles::<Add>())
                .vault(Vault::root(Binding::<Secret>::new(name)))
                .build()
                .unwrap_err();
            assert!(errors.iter().any(|error| matches!(error,
                DefinitionError::InvalidBindingName { name: bad, .. } if bad == name)));
        }
    }

    #[test]
    fn a_vault_names_its_root_and_older_roots_as_secret_bindings() {
        use crate::{Vault, bindings::Secret};
        const ROOT: Binding<Secret> = Binding::new("VAULT_ROOT");
        const OLD: Binding<Secret> = Binding::new("VAULT_ROOT_1");
        let plain = Model::builder("Test").aggregate::<Counter>(|a| a.handles::<Add>()).build();
        assert!(plain.unwrap().vault().is_none());
        let model = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .vault(Vault::root(ROOT).older([OLD]))
            .build()
            .unwrap();
        let vault = model.vault().unwrap();
        assert_eq!(vault.root_binding(), "VAULT_ROOT");
        assert_eq!(vault.older_bindings(), ["VAULT_ROOT_1"]);
        for name in ["VAULT_ROOT", "VAULT_ROOT_1"] {
            let binding = model.bindings().iter().find(|b| b.name == name).unwrap();
            assert_eq!(binding.kind, BindingKind::Secret, "{name}");
        }
    }

    #[test]
    fn key_objects_are_named_by_their_subject_and_exist_only_with_a_vault() {
        use crate::{Vault, bindings::Secret};
        const ROOT: Binding<Secret> = Binding::new("VAULT_ROOT");
        let key = Address::key("owner-17");
        assert_eq!(key.kind, ObjectKind::Key);
        assert_eq!(key.object_name("Test"), "Test.key:s/owner-17");
        let sealed = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .vault(Vault::root(ROOT))
            .build()
            .unwrap();
        assert_eq!(sealed.parse_object_name("Test.key:s/owner-17"), Some(key.clone()));
        assert_eq!(sealed.parse_object_name("Test.key:s/no spaces"), None);
        assert_eq!(sealed.parse_object_name("Test.key:o/owner-17"), None);
        let plain = Model::builder("Test").aggregate::<Counter>(|a| a.handles::<Add>()).build();
        assert_eq!(plain.unwrap().parse_object_name("Test.key:s/owner-17"), None);
    }

    #[test]
    fn caller_command_ids_are_checked() {
        use crate::{CommandIdError, check_command_id};
        assert_eq!(check_command_id("4f1c-9a"), Ok(()));
        assert_eq!(check_command_id(""), Err(CommandIdError::Empty));
        assert_eq!(check_command_id("~mine"), Err(CommandIdError::Reserved));
        assert_eq!(check_command_id("a b"), Err(CommandIdError::BadCharacter));
        assert_eq!(check_command_id("é"), Err(CommandIdError::BadCharacter));
        assert_eq!(check_command_id(&"x".repeat(128)), Ok(()));
        assert_eq!(check_command_id(&"x".repeat(129)), Err(CommandIdError::TooLong(129)));
    }

    #[test]
    fn build_reports_every_definition_error_at_once() {
        struct Lonely;
        impl Policy for Lonely {
            const NAME: &'static str = "Lonely";
        }
        struct Bad;
        impl Aggregate for Bad {
            const NAME: &'static str = "Bad/Name";
            type State = u32;
            type Event = CounterEvent;
            fn initial() -> u32 {
                0
            }
            fn evolve(_: &mut u32, _: &CounterEvent) {}
        }
        let errors = Model::builder("1bad")
            .aggregate::<Bad>(|a| a)
            .view::<Total>(|v| v.of::<Counter>())
            .policy::<Lonely>(|p| p.sends::<Counter, Add>())
            .build()
            .unwrap_err();
        let rendered: Vec<String> = errors.iter().map(ToString::to_string).collect();
        assert_eq!(errors.len(), 6, "{rendered:#?}");
        assert!(errors.contains(&DefinitionError::NoCommands { aggregate: "Bad/Name".into() }));
        assert!(errors.contains(&DefinitionError::UnknownAggregate {
            kind: ObjectKind::View,
            name: "Total".into(),
            aggregate: "Counter".into(),
        }));
        assert!(errors.contains(&DefinitionError::NoSources {
            kind: ObjectKind::Policy,
            name: "Lonely".into(),
        }));
        assert!(errors.contains(&DefinitionError::UnknownSend {
            policy: "Lonely".into(),
            aggregate: "Counter".into(),
            command: "Add".into(),
        }));
    }

    #[test]
    fn build_reports_duplicates_and_unregistered_sends_in_order() {
        /// Counter implements it but the model never registers it.
        #[derive(Debug, Serialize, Deserialize)]
        struct Reset;
        impl Command for Reset {
            const NAME: &'static str = "Reset";
            type Reply = ();
            type Rejection = String;
        }
        impl Handles<Reset> for Counter {
            fn decide(_: &u32, _: &Reset, _: &Cx<'_>) -> Result<Vec<CounterEvent>, String> {
                Ok(Vec::new())
            }
            fn reply(_: &u32, _: &[CounterEvent]) {}
        }

        let errors = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>().handles::<Add>())
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .view::<Total>(|v| v.of::<Counter>().of::<Counter>())
            .view::<Total>(|v| v.of::<Counter>())
            .policy::<Echo>(|p| p.of::<Counter>().sends::<Counter, Reset>())
            .build()
            .unwrap_err();
        assert_eq!(
            errors,
            vec![
                // Found while registering...
                DefinitionError::DuplicateCommand {
                    aggregate: "Counter".into(),
                    command: "Add".into()
                },
                DefinitionError::DuplicateSource {
                    kind: ObjectKind::View,
                    name: "Total".into(),
                    aggregate: "Counter".into(),
                },
                // ...then by build: aggregates first, then consumers.
                DefinitionError::Duplicate { kind: ObjectKind::Aggregate, name: "Counter".into() },
                DefinitionError::Duplicate { kind: ObjectKind::View, name: "Total".into() },
                DefinitionError::UnknownSend {
                    policy: "Echo".into(),
                    aggregate: "Counter".into(),
                    command: "Reset".into(),
                },
            ]
        );
    }

    #[test]
    fn manifest_names_the_durable_object_class() {
        let manifest = model().manifest();
        assert_eq!(manifest.class_name, "TestDomain");
        assert_eq!(manifest.binding, "DOMAIN");
        assert_eq!(manifest.aggregates[0].commands, vec!["Add".to_string()]);
    }

    // -----------------------------------------------------------------------------------------
    // Timers
    // -----------------------------------------------------------------------------------------

    /// Schedules an `Add { n: 1 }` to itself for every `Add` over 1, a second later; an `Add`
    /// of 7 also schedules a command the counter does not handle.
    struct Ticker;

    #[derive(Debug, Serialize, Deserialize)]
    struct Stop;

    impl Command for Stop {
        const NAME: &'static str = "Stop";
        type Reply = ();
        type Rejection = String;
    }

    impl Aggregate for Ticker {
        const NAME: &'static str = "Ticker";
        type State = u32;
        type Event = CounterEvent;

        fn initial() -> u32 {
            0
        }

        fn evolve(state: &mut u32, event: &CounterEvent) {
            Counter::evolve(state, event);
        }
    }

    impl Handles<Add> for Ticker {
        fn decide(_: &u32, cmd: &Add, cx: &Cx<'_>) -> Result<Vec<CounterEvent>, String> {
            if cmd.n > 1 {
                cx.schedule_self(crate::When::After(1_000), Add { n: 1 });
            }
            if cmd.n == 7 {
                cx.schedule_self(crate::When::After(1_000), Stop);
            }
            if cmd.n == 0 { Err("zero".into()) } else { Ok(vec![CounterEvent::Added { n: cmd.n }]) }
        }

        fn reply(state: &u32, _: &[CounterEvent]) -> u32 {
            *state
        }
    }

    #[test]
    fn scheduled_self_commands_are_part_of_the_commit() {
        let model = Model::builder("Test").aggregate::<Ticker>(|a| a.handles::<Add>()).build();
        let model = model.unwrap();
        let kit = model.aggregate("Ticker").unwrap();
        let handle = |n: u32, meta: &SendMeta| {
            kit.handle(HandleInput {
                id: "t",
                state: None,
                version: 3,
                command: "Add",
                payload: &json!({ "n": n }),
                meta,
                now: 5_000,
                hlc: 900,
            })
        };
        let meta =
            SendMeta { context: Context::from([("actor".into(), json!("ann"))]), ..meta("c-1") };
        let Handled::Accepted(commit) = handle(2, &meta).unwrap() else { panic!("accepted") };
        assert_eq!(commit.timers.len(), 1);
        let TimerOp::Schedule(timer) = &commit.timers[0] else { panic!("a schedule") };
        assert_eq!(timer.when, crate::When::After(1_000));
        assert_eq!(timer.outgoing.target, Address::aggregate("Ticker", "t").into());
        let Message::Command { command, payload, meta: sent } = &timer.outgoing.message else {
            panic!("a command")
        };
        assert_eq!((command.as_str(), payload), ("Add", &json!({ "n": 1 })));
        assert_eq!(sent.command_id, reserved_id(&["self", "c-1", "0"]), "derived, so stable");
        assert_eq!(timer.key, sent.command_id);
        assert_eq!(sent.correlation_id, "c-1");
        assert_eq!(sent.context, meta.context, "it acts for the same caller");
        assert_eq!(sent.hlc, commit.events[0].meta.hlc, "stamped after the commit's events");
        let Handled::Accepted(again) = handle(2, &meta).unwrap() else { panic!("accepted") };
        assert_eq!(again.timers, commit.timers);

        // A command that schedules nothing, a rejected one, and one that schedules a command
        // the aggregate does not handle.
        let Handled::Accepted(plain) = handle(1, &meta).unwrap() else { panic!("accepted") };
        assert!(plain.timers.is_empty());
        assert!(matches!(handle(0, &meta).unwrap(), Handled::Rejected { .. }));
        assert_eq!(
            handle(7, &meta).unwrap_err(),
            KitError::UnhandledSelfCommand { aggregate: "Ticker".into(), command: "Stop".into() }
        );
    }

    #[test]
    fn decide_called_directly_drops_its_timers() {
        let context = Context::new();
        let cx = Cx::new("t", 0, 0, "c-1", &context);
        assert_eq!(
            <Ticker as Handles<Add>>::decide(&0, &Add { n: 2 }, &cx),
            Ok(vec![CounterEvent::Added { n: 2 }])
        );
    }

    /// Schedules a reminder (`Add { n: 1 }` to "echo") keyed "remind" on every event, and
    /// cancels it on an `Add` of 5; on an `Add` of 9, uses a key that is too long.
    struct Snooze;

    impl Policy for Snooze {
        const NAME: &'static str = "Snooze";
    }

    impl PolicyOf<Counter> for Snooze {
        fn react(e: &Envelope<CounterEvent>, fx: &mut Effects) {
            let CounterEvent::Added { n } = e.event;
            fx.send::<Counter, Add>("echo", Add { n });
            match n {
                5 => fx.cancel("remind"),
                9 => fx.schedule::<Counter, Add>(
                    "k".repeat(crate::MAX_TIMER_KEY_LEN + 1),
                    crate::When::At(0),
                    "echo",
                    Add { n: 1 },
                ),
                _ => fx.schedule::<Counter, Add>(
                    "remind",
                    crate::When::After(500),
                    "echo",
                    Add { n: 1 },
                ),
            }
        }
    }

    #[test]
    fn policy_timers_take_ids_from_their_event_and_key() {
        let model = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .policy::<Snooze>(|p| p.of::<Counter>().sends::<Counter, Add>())
            .build()
            .unwrap();
        let policy = model.consumer(ObjectKind::Policy, "Snooze").unwrap();
        let source = StreamId::new("Counter", "c-1");
        let event = |n: u32| StoredEvent {
            seq: 4,
            kind: "Added".into(),
            rev: 1,
            payload: json!({"type": "Added", "n": n}),
            meta: EventMeta {
                command_id: "x".into(),
                correlation_id: "corr".into(),
                at: 0,
                hlc: 77,
                decision: None,
            },
        };
        let first = policy.apply("p", &mut Json::Null, &source, &event(2), &[]).unwrap();
        assert_eq!(first, policy.apply("p", &mut Json::Null, &source, &event(2), &[]).unwrap());
        let [TimerOp::Schedule(timer)] = first.timers.as_slice() else { panic!("{first:?}") };
        assert_eq!((timer.key.as_str(), timer.when), ("remind", crate::When::After(500)));
        let (Message::Command { meta: sent, .. }, Message::Command { meta: timed, .. }) =
            (&first.outbox[0].message, &timer.outgoing.message)
        else {
            panic!("commands")
        };
        assert_eq!(
            timed.command_id,
            reserved_id(&["policy", "Snooze", "p", "Counter/c-1", "4", "timer", "remind"])
        );
        assert_ne!(timed.command_id, sent.command_id, "a send and a timer never share an id");
        assert_eq!((timed.correlation_id.as_str(), timed.hlc), ("corr", 77));

        let cancelled = policy.apply("p", &mut Json::Null, &source, &event(5), &[]).unwrap();
        assert_eq!(cancelled.timers, [TimerOp::Cancel("remind".into())]);
        assert_eq!(
            policy.apply("p", &mut Json::Null, &source, &event(9), &[]).unwrap_err(),
            KitError::InvalidTimerKey { key: "k".repeat(40), bytes: crate::MAX_TIMER_KEY_LEN + 1 }
        );
    }

    #[test]
    fn a_policy_timer_must_send_a_declared_command() {
        let model = Model::builder("Test")
            .aggregate::<Counter>(|a| a.handles::<Add>())
            .policy::<Snooze>(|p| p.of::<Counter>())
            .build()
            .unwrap();
        let policy = model.consumer(ObjectKind::Policy, "Snooze").unwrap();
        let event = StoredEvent {
            seq: 1,
            kind: "Added".into(),
            rev: 1,
            payload: json!({"type": "Added", "n": 2}),
            meta: EventMeta {
                command_id: "x".into(),
                correlation_id: "corr".into(),
                at: 0,
                hlc: 77,
                decision: None,
            },
        };
        let source = StreamId::new("Counter", "c-1");
        assert!(matches!(
            policy.apply("p", &mut Json::Null, &source, &event, &[]).unwrap_err(),
            KitError::UndeclaredSend { .. }
        ));
    }

    #[test]
    fn when_resolves_against_the_commit_and_stays_exact() {
        use crate::When;
        assert_eq!(When::After(500).resolve(1_000), 1_500);
        assert_eq!(When::At(200).resolve(1_000), 200, "a time in the past fires at once");
        assert_eq!(When::After(u64::MAX).resolve(1_000), crate::MAX_SAFE_INTEGER as u64);
        assert_eq!(serde_json::to_value(When::After(5)).unwrap(), json!({"after": 5}));
    }
}
