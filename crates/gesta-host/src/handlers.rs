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

use std::{
    collections::BTreeMap,
    future::Future,
    marker::PhantomData,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    task::{Context, Poll},
};

use gesta_core::{
    Aggregate, DROPPED_KIND, Envelope, Handler, Message, Model, StoredEvent, StreamId, envelope,
};

use crate::{ItemOutcome, Lane, LaneReport, Note};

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

type Call<'a> = Pin<Box<dyn Future<Output = Result<(), SinkError>> + 'a>>;

/// A [`HandlerOf`] with its event type erased: items in, the typed call out.
trait Erased {
    fn write<'a>(&'a self, projection: &str, items: &[(&StreamId, &StoredEvent)]) -> Call<'a>;
    fn rewrite<'a>(&'a self, projection: &str, items: &[RewriteItem<'_>]) -> Call<'a>;
}

struct RewriteItem<'a> {
    source: &'a StreamId,
    rewrite: &'a str,
    old: &'a StoredEvent,
    new: Option<&'a StoredEvent>,
}

struct Typed<A, H>(H, PhantomData<fn() -> A>);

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
        Box::pin(async move { self.0.write(&batch?).await })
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
        Box::pin(async move { self.0.rewrite(&batch?).await })
    }
}

/// A platform's handler implementations, one per `(projection, aggregate)` the model declares.
#[derive(Default)]
pub struct Handlers {
    by_pair: BTreeMap<(&'static str, &'static str), Box<dyn Erased>>,
}

impl Handlers {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add `handler`, which writes `H::For`'s events of `A`. A second for the same pair replaces
    /// the first.
    pub fn with<A: Aggregate, H: HandlerOf<A>>(mut self, handler: H) -> Self {
        let pair = (<H::For as Handler>::NAME, A::NAME);
        self.by_pair.insert(pair, Box::new(Typed::<A, H>(handler, PhantomData)));
        self
    }

    /// Refuse a set that misses a pair `model` declares, naming every one missing.
    pub fn check(&self, model: &Model) -> Result<(), String> {
        let mut missing = Vec::new();
        for handler in model.handlers() {
            for source in &handler.sources {
                if !self.by_pair.keys().any(|(p, a)| *p == handler.name && *a == source) {
                    missing.push(format!("{} of {source}", handler.name));
                }
            }
        }
        match missing.is_empty() {
            true => Ok(()),
            false => Err(format!("no handler for {}", missing.join(", "))),
        }
    }

    fn get(&self, projection: &str, aggregate: &str) -> Option<&dyn Erased> {
        self.by_pair
            .iter()
            .find(|((p, a), _)| *p == projection && *a == aggregate)
            .map(|(_, handler)| handler.as_ref())
    }
}

/// A future that turns a panic while polling it into an error ([`SinkError::Refused`]): a
/// handler that panics fails its call, not the drain. It catches only where panics unwind
/// (natively, and Workers built with `--panic-unwind`).
struct CatchUnwind<'a>(Call<'a>);

impl Future for CatchUnwind<'_> {
    type Output = Result<(), SinkError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let call = &mut self.0;
        match catch_unwind(AssertUnwindSafe(|| call.as_mut().poll(cx))) {
            Ok(poll) => poll,
            Err(panic) => {
                let text = panic
                    .downcast_ref::<&str>()
                    .map(|text| (*text).to_string())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "a panic".into());
                Poll::Ready(Err(SinkError::Refused(format!("the handler panicked: {text}"))))
            }
        }
    }
}

/// One item of a sink lane, ready to send.
enum Item<'a> {
    Write(&'a StreamId, &'a StoredEvent),
    Rewrite(RewriteItem<'a>),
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
        _ => None,
    }
}

/// Deliver a `sink:{projection}` lane with `handlers`: its items in calls of at most the
/// projection's batch (one at a time when the lane is [`Lane::narrow`]), in order, stopping at
/// the first call that fails.
pub async fn deliver(handlers: &Handlers, model: &Model, lane: &Lane) -> LaneReport {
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
                _ => break,
            }
            if writes.len() + rewrites.len() >= most {
                break;
            }
        }
        let size = writes.len() + rewrites.len() + nothing;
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
        let call = match writes.is_empty() {
            true => handler.rewrite(projection, &rewrites),
            false => handler.write(projection, &writes),
        };
        match CatchUnwind(call).await {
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
