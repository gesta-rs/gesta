//! Keepers: where the events a compaction removes go.
//!
//! The model declares a compaction ([`gesta_core::Compaction`]); each platform is handed what
//! keeps the events it removes, a [`Keeper`], beside its handler projections' writers
//! ([`Handlers::keeper`]). An instance removes a page of events only after its keeper took it,
//! and hands over the same page again if it cannot tell that it did. [`Discard`] keeps nothing.
//!
//! A rewrite or delete of the instance reaches what its keeper holds through a lane of its own,
//! `keeper:{compaction}` ([`deliver`]).

use std::{
    future::Future,
    marker::PhantomData,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    task::{Context, Poll},
};

use gesta_core::{Aggregate, Compaction, Message, Model, Recalled, Stored, StoredEvent, StreamId};

use crate::{ItemOutcome, Lane, LaneReport, Note, RemovedPage, handlers::Handlers};

/// Keeps the events compaction `C` removes, wherever the application wants them: a bucket, a
/// warehouse, nowhere. It may do I/O, and must not panic; a panic counts as a failure. It bounds
/// its own calls: one that never ends holds its object's alarm.
pub trait Keeper<C: Compaction>: 'static {
    /// Keep a page of events, about to be removed. It may come again: dedupe by
    /// [`Removed::key`]. While it fails, nothing is removed, and the page is sent again after a
    /// wait that doubles up to [`crate::Limits::max_backoff`].
    fn keep(&self, page: &Removed<'_, C::Of>) -> impl Future<Output = Result<(), KeepError>>;

    /// Apply a rewrite or a delete of the instance to the events kept for it. It may come again,
    /// and is sent again, without limit, until it succeeds. No page comes meanwhile: a later page
    /// holds what the rewrite made of its events.
    ///
    /// An id may hold a `/`. A keeper that deletes by prefix escapes it first, or one instance's
    /// prefix covers another's pages.
    fn recall(&self, recall: &Recall<'_>) -> impl Future<Output = Result<(), KeepError>>;
}

/// Why a keeper did not do what it was asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeepError(pub String);

impl<T: Into<String>> From<T> for KeepError {
    fn from(problem: T) -> Self {
        Self(problem.into())
    }
}

/// A page of an instance's history, about to be removed.
pub struct Removed<'a, A: Aggregate> {
    page: &'a RemovedPage,
    _marker: PhantomData<fn() -> A>,
}

impl<'a, A: Aggregate> Removed<'a, A> {
    /// The instance.
    pub fn stream(&self) -> &'a StreamId {
        &self.page.stream
    }

    /// The first position of the page.
    pub fn first(&self) -> u64 {
        self.page.first
    }

    /// The last position of the page.
    pub fn last(&self) -> u64 {
        self.page.last
    }

    /// `{stream}/{first}-{last}`: the same each time this page is sent, unless the instance was
    /// rewritten, or more of its history could go, in between. A page sent again always starts at
    /// the same position, so one that is longer covers the one before it.
    pub fn key(&self) -> String {
        format!("{}/{}-{}", self.page.stream, self.page.first, self.page.last)
    }

    /// Its events, in order: as stored, and read through the upcasters. An event a rewrite
    /// dropped holds nothing, and is left out.
    pub fn events(&self) -> impl Iterator<Item = Stored<'a, A>> {
        self.page.events.iter().map(Stored::new)
    }

    /// Its events as stored, to write as JSON.
    pub fn stored(&self) -> &'a [StoredEvent] {
        &self.page.events
    }
}

/// A rewrite or a delete of an instance, for the copies a keeper, or a handler projection's
/// store ([`crate::handlers::RecallHandlerOf`]), holds of events the instance has removed.
#[derive(Debug, Clone, PartialEq)]
pub struct Recall<'a> {
    /// The instance.
    pub stream: &'a StreamId,
    /// The rewrite's id: the same each time this recall is sent.
    pub rewrite: &'a str,
    /// The last position to apply it to. For a keeper, the version of the instance's last
    /// compaction: it was sent no event after it. For a handler projection, the last event the
    /// instance had removed: the handler hears of each later one by itself
    /// ([`crate::handlers::HandlerOf::rewrite`]).
    pub through: u64,
    /// What to apply.
    pub what: Recalled<'a>,
}

impl<'a> Recall<'a> {
    /// The recall `message` carries, if it is one.
    pub(crate) fn read(message: &'a Message) -> Option<Self> {
        match message {
            Message::Recall { source, rewrite, name, input, through, .. } => Some(Self {
                stream: source,
                rewrite,
                through: *through,
                what: Recalled::new(name, input),
            }),
            _ => None,
        }
    }
}

/// Keeps nothing: the events a compaction removes are gone.
#[derive(Debug, Clone, Copy, Default)]
pub struct Discard;

impl<C: Compaction> Keeper<C> for Discard {
    async fn keep(&self, _: &Removed<'_, C::Of>) -> Result<(), KeepError> {
        Ok(())
    }

    async fn recall(&self, _: &Recall<'_>) -> Result<(), KeepError> {
        Ok(())
    }
}

type Call<'a> = Pin<Box<dyn Future<Output = Result<(), KeepError>> + 'a>>;

/// A [`Keeper`] with its compaction's types erased.
pub(crate) trait ErasedKeeper {
    fn keep<'a>(&'a self, page: &'a RemovedPage) -> Call<'a>;
    fn recall<'a>(&'a self, recall: &'a Recall<'a>) -> Call<'a>;
}

pub(crate) struct TypedKeeper<C, K>(pub(crate) K, pub(crate) PhantomData<fn() -> C>);

impl<C: Compaction, K: Keeper<C>> ErasedKeeper for TypedKeeper<C, K> {
    fn keep<'a>(&'a self, page: &'a RemovedPage) -> Call<'a> {
        Box::pin(async move { self.0.keep(&Removed { page, _marker: PhantomData }).await })
    }

    fn recall<'a>(&'a self, recall: &'a Recall<'a>) -> Call<'a> {
        Box::pin(self.0.recall(recall))
    }
}

/// Hand `page` to the keeper of its aggregate's compaction. A page of dropped events alone holds
/// nothing to keep, and is not sent.
pub async fn keep(handlers: &Handlers, model: &Model, page: &RemovedPage) -> Result<(), KeepError> {
    if page.events.is_empty() {
        return Ok(());
    }
    let keeper = keeper_of(handlers, model, &page.stream)?;
    CatchUnwind(keeper.keep(page)).await.unwrap_or_else(panicked)
}

/// Send `recall` to the keeper of its aggregate's compaction.
async fn recall(handlers: &Handlers, model: &Model, recall: &Recall<'_>) -> Result<(), KeepError> {
    let keeper = keeper_of(handlers, model, recall.stream)?;
    CatchUnwind(keeper.recall(recall)).await.unwrap_or_else(panicked)
}

/// Deliver a `keeper:{compaction}` lane with `handlers`: its recalls in order, stopping at the
/// first the keeper does not take. A failure counts no attempt: the lane waits, and sends it
/// again until the keeper takes it.
pub async fn deliver(handlers: &Handlers, model: &Model, lane: &Lane) -> LaneReport {
    deliver_observed(handlers, model, lane, crate::observe::unobserved).await
}

/// Each recall is a separate send. A refusal leaves the suffix unsent.
#[doc(hidden)]
pub async fn deliver_observed<F: FnOnce(crate::observe::Outcome)>(
    handlers: &Handlers,
    model: &Model,
    lane: &Lane,
    mut begin: impl FnMut(usize) -> Option<crate::observe::Scope<F>>,
) -> LaneReport {
    use crate::observe::Outcome;
    let mut outcomes = Vec::with_capacity(lane.items.len());
    for item in &lane.items {
        let taken = match Recall::read(&item.message) {
            Some(next) => {
                let scope = begin(1);
                let answer = recall(handlers, model, &next).await;
                if let Some(scope) = scope {
                    scope.finish(if answer.is_ok() {
                        Outcome::Succeeded
                    } else {
                        Outcome::Unavailable
                    });
                }
                answer
            }
            None => {
                Err(KeepError(format!("a {} lane holds a message it cannot send", lane.target)))
            }
        };
        match taken {
            Ok(()) => outcomes.push(ItemOutcome::Delivered { note: Note::Applied }),
            Err(KeepError(error)) => {
                outcomes.push(ItemOutcome::Unavailable { error });
                break;
            }
        }
    }
    LaneReport::from_outcomes(lane, &outcomes)
}

fn keeper_of<'a>(
    handlers: &'a Handlers,
    model: &Model,
    stream: &StreamId,
) -> Result<&'a dyn ErasedKeeper, KeepError> {
    let kit = model
        .compaction(&stream.aggregate)
        .ok_or_else(|| KeepError(format!("no compaction of {}", stream.aggregate)))?;
    handlers.keeper_of(kit.name()).ok_or_else(|| KeepError(format!("no keeper for {}", kit.name())))
}

fn panicked(panic: String) -> Result<(), KeepError> {
    Err(KeepError(format!("the keeper panicked: {panic}")))
}

/// A future that turns a panic while polling it into an error, its message: application code
/// that panics fails its call, not the alarm. It catches only where panics unwind (natively, and
/// Workers built with `--panic-unwind`).
pub(crate) struct CatchUnwind<F>(pub(crate) F);

impl<F: Future + Unpin> Future for CatchUnwind<F> {
    type Output = Result<F::Output, String>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let call = &mut self.0;
        match catch_unwind(AssertUnwindSafe(|| Pin::new(call).poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(panic) => {
                let text = panic
                    .downcast_ref::<&str>()
                    .map(|text| (*text).to_string())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "a panic".into());
                Poll::Ready(Err(text))
            }
        }
    }
}
