//! Handler projections: an async handler per `(projection, aggregate)` that writes each stream's
//! events to a store gesta cannot reach transactionally (a search index, a warehouse, an HTTP
//! API), at least once and in order per stream.
//!
//! The model declares a handler projection ([`gesta_core::Handler`],
//! [`gesta_core::ModelBuilder::handler`]); each platform builds its implementations
//! ([`HandlerOf`]) into a [`Handlers`] set. A source object keeps one lane per handler
//! projection, `sink:{name}`, and the drain delivers it with [`deliver`]: the lane's items cut
//! into calls of at most the projection's `batch` entries, in order.
//!
//! - `Ok`: those entries are delivered.
//! - [`SinkError::Unavailable`]: no attempt is counted; the lane backs off, 1 s doubling to
//!   [`crate::Limits::max_backoff`].
//! - [`SinkError::Refused`], or a panic: the call's first entry counts an attempt, and the lane's
//!   next delivery sends one entry at a time ([`Lane::narrow`]), so the entry at fault is found.
//!   After [`crate::Limits::max_attempts`] it is dead-lettered and the lane **stops**: its rows
//!   stay, and nothing more is sent until the stop is replayed or skipped.
//!
//! Every entry carries a key, `{projection}/{stream}/{seq}`, the same at every delivery: a
//! store dedupes by it, or takes `seq` as the document's version.
//!
//! An instance that was compacted ([`gesta_core::Compaction`]) no longer holds the events a
//! rewrite or delete should reach, so it sends the handler the rewrite itself
//! ([`RecallHandlerOf`]).

use std::{collections::BTreeMap, future::Future, marker::PhantomData, pin::Pin};

use gesta_core::{
    Aggregate, Compaction, DROPPED_KIND, Envelope, Handler, Message, Model, StoredEvent, StreamId,
    envelope,
};

use crate::{
    ItemOutcome, Lane, LaneReport, Note,
    compaction::{CatchUnwind, ErasedKeeper, Keeper, Recall, TypedKeeper},
};

/// One event, as a handler hears it.
#[derive(Debug, Clone, PartialEq)]
pub struct Entry<E> {
    /// `{projection}/{stream}/{seq}`: the same at every delivery of this event.
    pub key: String,
    pub envelope: Envelope<E>,
}

/// One event a rewrite changed after the handler had heard it.
#[derive(Debug, Clone, PartialEq)]
pub struct RewriteEntry<E> {
    /// The rewritten event's [`Entry::key`].
    pub key: String,
    /// The rewrite's id.
    pub rewrite: String,
    pub old: Envelope<E>,
    /// `None`: dropped, or deleted.
    pub new: Option<Envelope<E>>,
}

/// Why a handler did not write a batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SinkError {
    /// The store did not answer, or asked to wait (408, 429, 5xx). No attempt is counted.
    Unavailable(String),
    /// The store refused the batch. Counts an attempt.
    Refused(String),
}

/// What writes one handler projection's events of aggregate `A` to its store. Built by the
/// platform (a Worker's `handlers` function, or a story's [`Handlers`]); it may do I/O. Each
/// call carries events of one stream, in order. Like every domain function it must not panic;
/// a panic counts as a refused attempt.
pub trait HandlerOf<A: Aggregate>: 'static {
    /// The projection it implements.
    type For: Handler;

    /// Write `batch`, all of it or none of it as far as the caller can tell: an error sends the
    /// whole batch again later. Entries already written may come again; dedupe by
    /// [`Entry::key`].
    fn write(&self, batch: &[Entry<A::Event>]) -> impl Future<Output = Result<(), SinkError>>;

    /// Hear what rewrites did to events already written, in order with the stream's writes. A
    /// projection whose sources cannot be rewritten never hears one.
    fn rewrite(
        &self,
        batch: &[RewriteEntry<A::Event>],
    ) -> impl Future<Output = Result<(), SinkError>>;
}

/// A handler that can apply a rewrite or a delete to what it wrote of events their instance has
/// since removed. Every handler of an aggregate that can be both compacted and rewritten (or
/// deleted) needs one: add it with [`Handlers::with_recall`].
pub trait RecallHandlerOf<A: Aggregate>: HandlerOf<A> {
    /// Apply `recall` to the entries of its stream at or below its `through`, in order with the
    /// stream's writes. The events are gone, so there is no new version to write: delete or
    /// blank them. It may come again, with the same [`Recall::rewrite`].
    fn recall(&self, recall: &Recall<'_>) -> impl Future<Output = Result<(), SinkError>>;
}

type Call<'a> = Pin<Box<dyn Future<Output = Result<(), SinkError>> + 'a>>;

/// A [`HandlerOf`] with its event type erased: items in, the typed call out.
trait Erased {
    fn write<'a>(&'a self, projection: &str, items: &[(&StreamId, &StoredEvent)]) -> Call<'a>;
    fn rewrite<'a>(&'a self, projection: &str, items: &[RewriteItem<'_>]) -> Call<'a>;
    /// `None` if it was added without a recall ([`Handlers::with`]).
    fn recall<'a>(&'a self, recall: &'a Recall<'a>) -> Option<Call<'a>>;
    fn recalls(&self) -> bool;
}

struct RewriteItem<'a> {
    source: &'a StreamId,
    rewrite: &'a str,
    old: &'a StoredEvent,
    new: Option<&'a StoredEvent>,
}

struct Typed<A, H> {
    handler: H,
    recall: Option<RecallFn<H>>,
    _marker: PhantomData<fn() -> A>,
}

/// `H`'s [`RecallHandlerOf::recall`], for a handler added with it.
type RecallFn<H> = for<'a> fn(&'a H, &'a Recall<'a>) -> Call<'a>;

fn key(projection: &str, source: &StreamId, seq: u64) -> String {
    format!("{projection}/{source}/{seq}")
}

fn decode<A: Aggregate>(
    source: &StreamId,
    event: &StoredEvent,
) -> Result<Envelope<A::Event>, SinkError> {
    envelope::<A>(source, event).map_err(|error| {
        SinkError::Refused(format!("event {} of {source} does not decode: {error}", event.seq))
    })
}

impl<A: Aggregate, H: HandlerOf<A>> Erased for Typed<A, H> {
    fn write<'a>(&'a self, projection: &str, items: &[(&StreamId, &StoredEvent)]) -> Call<'a> {
        let batch: Result<Vec<_>, _> = items
            .iter()
            .map(|(source, event)| {
                Ok(Entry {
                    key: key(projection, source, event.seq),
                    envelope: decode::<A>(source, event)?,
                })
            })
            .collect();
        Box::pin(async move { self.handler.write(&batch?).await })
    }

    fn rewrite<'a>(&'a self, projection: &str, items: &[RewriteItem<'_>]) -> Call<'a> {
        let batch: Result<Vec<_>, _> = items
            .iter()
            .map(|item| {
                Ok(RewriteEntry {
                    key: key(projection, item.source, item.old.seq),
                    rewrite: item.rewrite.to_string(),
                    old: decode::<A>(item.source, item.old)?,
                    new: item.new.map(|new| decode::<A>(item.source, new)).transpose()?,
                })
            })
            .collect();
        Box::pin(async move { self.handler.rewrite(&batch?).await })
    }

    fn recall<'a>(&'a self, recall: &'a Recall<'a>) -> Option<Call<'a>> {
        self.recall.map(|call| call(&self.handler, recall))
    }

    fn recalls(&self) -> bool {
        self.recall.is_some()
    }
}

/// A platform's implementations of what the model declares and gesta cannot do itself: a
/// handler per `(projection, aggregate)`, and a keeper per compaction.
#[derive(Default)]
pub struct Handlers {
    by_pair: BTreeMap<(&'static str, &'static str), Box<dyn Erased>>,
    keepers: BTreeMap<&'static str, Box<dyn ErasedKeeper>>,
}

impl Handlers {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add `handler`, which writes `H::For`'s events of `A`. A second for the same pair replaces
    /// the first.
    pub fn with<A: Aggregate, H: HandlerOf<A>>(self, handler: H) -> Self {
        self.add::<A, H>(handler, None)
    }

    /// [`Handlers::with`], for a handler that also applies recalls: what an aggregate that can be
    /// both compacted and rewritten needs.
    pub fn with_recall<A: Aggregate, H: RecallHandlerOf<A>>(self, handler: H) -> Self {
        self.add::<A, H>(handler, Some(|handler, recall| Box::pin(handler.recall(recall))))
    }

    fn add<A: Aggregate, H: HandlerOf<A>>(
        mut self,
        handler: H,
        recall: Option<RecallFn<H>>,
    ) -> Self {
        let pair = (<H::For as Handler>::NAME, A::NAME);
        let typed = Typed::<A, H> { handler, recall, _marker: PhantomData };
        self.by_pair.insert(pair, Box::new(typed));
        self
    }

    /// Give the events compaction `C` removes to `keeper`. A second for the same compaction
    /// replaces the first.
    pub fn keeper<C: Compaction, K: Keeper<C>>(mut self, keeper: K) -> Self {
        self.keepers.insert(C::NAME, Box::new(TypedKeeper::<C, K>(keeper, PhantomData)));
        self
    }

    /// Refuse a set that misses what `model` declares, naming every one missing: a handler, a
    /// handler's recall, for an aggregate that can be both compacted and rewritten, or a keeper.
    pub fn check(&self, model: &Model) -> Result<(), String> {
        let (mut missing, mut unrecalled) = (Vec::new(), Vec::new());
        for handler in model.handlers() {
            for source in &handler.sources {
                match self.get(&handler.name, source) {
                    None => missing.push(format!("{} of {source}", handler.name)),
                    Some(found) if model.recalls(source) && !found.recalls() => {
                        unrecalled.push(format!("{} of {source}", handler.name));
                    }
                    Some(_) => {}
                }
            }
        }
        let kept: Vec<&str> = model
            .compactions()
            .map(|compaction| compaction.name())
            .filter(|name| self.keeper_of(name).is_none())
            .collect();
        let mut problems = Vec::new();
        if !missing.is_empty() {
            problems.push(format!("no handler for {}", missing.join(", ")));
        }
        if !unrecalled.is_empty() {
            problems.push(format!(
                "no recall handler (add it with Handlers::with_recall) for {}",
                unrecalled.join(", ")
            ));
        }
        if !kept.is_empty() {
            problems.push(format!("no keeper for {}", kept.join(", ")));
        }
        match problems.is_empty() {
            true => Ok(()),
            false => Err(problems.join("; ")),
        }
    }

    pub(crate) fn keeper_of(&self, compaction: &str) -> Option<&dyn ErasedKeeper> {
        self.keepers.get(compaction).map(|keeper| keeper.as_ref())
    }

    fn get(&self, projection: &str, aggregate: &str) -> Option<&dyn Erased> {
        self.by_pair
            .iter()
            .find(|((p, a), _)| *p == projection && *a == aggregate)
            .map(|(_, handler)| handler.as_ref())
    }
}

/// One item of a sink lane, ready to send.
enum Item<'a> {
    Write(&'a StreamId, &'a StoredEvent),
    Rewrite(RewriteItem<'a>),
    /// Sent alone.
    Recall(Recall<'a>),
    /// A dropped event: nothing to write, delivered as is.
    Nothing,
}

fn item(message: &Message) -> Option<Item<'_>> {
    match message {
        Message::Sink { event, .. } if event.kind == DROPPED_KIND => Some(Item::Nothing),
        Message::Sink { source, event, .. } => Some(Item::Write(source, event)),
        Message::RewriteSink { source, rewrite, old, new, .. } => {
            Some(Item::Rewrite(RewriteItem { source, rewrite, old, new: new.as_ref() }))
        }
        Message::Recall { .. } => Recall::read(message).map(Item::Recall),
        _ => None,
    }
}

/// Deliver a `sink:{projection}` lane with `handlers`: its items in calls of at most the
/// projection's batch (one at a time when the lane is [`Lane::narrow`]), in order, stopping at
/// the first call that fails.
pub async fn deliver(handlers: &Handlers, model: &Model, lane: &Lane) -> LaneReport {
    deliver_observed(handlers, model, lane, crate::observe::unobserved).await
}

/// A dropped event consumes a row but makes no call. Narrow retries each have their own scope.
#[doc(hidden)]
pub async fn deliver_observed<F: FnOnce(crate::observe::Outcome)>(
    handlers: &Handlers,
    model: &Model,
    lane: &Lane,
    mut begin: impl FnMut(usize) -> Option<crate::observe::Scope<F>>,
) -> LaneReport {
    use crate::observe::Outcome;
    let Some(projection) = lane.target.strip_prefix("sink:") else {
        return LaneReport::failed(lane, format!("{} is not a sink lane", lane.target), false);
    };
    let Some(info) = model.handler(projection) else {
        return LaneReport::failed(lane, format!("no handler projection {projection}"), true);
    };
    let most = if lane.narrow { 1 } else { info.batch.max(1) };
    let mut outcomes: Vec<ItemOutcome> = Vec::with_capacity(lane.items.len());
    let mut at = 0;
    while at < lane.items.len() {
        // A call: the next items of one kind, at most `most` of them.
        let mut writes = Vec::new();
        let mut rewrites = Vec::new();
        let mut nothing = 0;
        let mut recall = None;
        let mut source = None;
        for delivered in lane.items.iter().skip(at) {
            let Some(next) = item(&delivered.message) else {
                if writes.is_empty() && rewrites.is_empty() && nothing == 0 {
                    let error = format!("a {} lane holds a message it cannot send", lane.target);
                    outcomes.push(ItemOutcome::failed(error, true));
                }
                break;
            };
            match next {
                Item::Nothing if writes.is_empty() && rewrites.is_empty() => nothing += 1,
                Item::Write(from, event) if rewrites.is_empty() && nothing == 0 => {
                    source.get_or_insert(from);
                    writes.push((from, event));
                }
                Item::Rewrite(rewrite) if writes.is_empty() && nothing == 0 => {
                    source.get_or_insert(rewrite.source);
                    rewrites.push(rewrite);
                }
                Item::Recall(next) if source.is_none() && nothing == 0 => {
                    source = Some(next.stream);
                    recall = Some(next);
                    break;
                }
                _ => break,
            }
            if writes.len() + rewrites.len() >= most {
                break;
            }
        }
        let size = writes.len() + rewrites.len() + usize::from(recall.is_some()) + nothing;
        if size == 0 {
            break;
        }
        if nothing > 0 {
            outcomes.extend((0..nothing).map(|_| ItemOutcome::Delivered { note: Note::Applied }));
            at += nothing;
            continue;
        }
        let Some(source) = source else { break };
        let Some(handler) = handlers.get(projection, &source.aggregate) else {
            let error = format!("no handler for {projection} of {}", source.aggregate);
            outcomes.push(ItemOutcome::failed(error, true));
            break;
        };
        let call = match &recall {
            Some(recall) => match handler.recall(recall) {
                Some(call) => call,
                // The platform refuses such a set at its start ([`Handlers::check`]).
                None => {
                    let error = format!("{projection} of {} takes no recall", source.aggregate);
                    outcomes.push(ItemOutcome::Unavailable { error });
                    break;
                }
            },
            None if writes.is_empty() => handler.rewrite(projection, &rewrites),
            None => handler.write(projection, &writes),
        };
        let scope = begin(size);
        let answer = CatchUnwind(call).await.unwrap_or_else(|panic| {
            Err(SinkError::Refused(format!("the handler panicked: {panic}")))
        });
        if let Some(scope) = scope {
            scope.finish(match &answer {
                Ok(()) => Outcome::Succeeded,
                Err(SinkError::Unavailable(_)) => Outcome::Unavailable,
                Err(SinkError::Refused(_)) => Outcome::Rejected,
            });
        }
        match answer {
            Ok(()) => {
                outcomes.extend((0..size).map(|_| ItemOutcome::Delivered { note: Note::Applied }));
                at += size;
            }
            Err(SinkError::Unavailable(error)) => {
                outcomes.push(ItemOutcome::Unavailable { error });
                break;
            }
            Err(SinkError::Refused(error)) => {
                outcomes.push(ItemOutcome::failed(error, true));
                break;
            }
        }
    }
    LaneReport::from_outcomes(lane, &outcomes)
}
