use std::{
    cell::Cell,
    future::poll_fn,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::pin,
};

use gesta_core::Model;
use opentelemetry::metrics::Meter;
use tracing::{Dispatch, Span, dispatcher, field::Empty, info_span};

use super::{Adapter, Declared, Fact, Lane, Operation, Outcome, observe, signals};

pub(super) struct Sink {
    pub dispatch: Dispatch,
    pub signals: signals::Signals,
    pub failed: Cell<bool>,
}

impl Adapter {
    pub(crate) fn new(meter: Meter) -> Self {
        let sink = catch_unwind(AssertUnwindSafe(|| {
            Box::new(Sink {
                dispatch: dispatcher::get_default(Clone::clone),
                signals: signals::Signals::new(meter),
                failed: Cell::new(false),
            })
        }))
        .ok();
        Self {
            sink,
            #[cfg(test)]
            enabled: Cell::new(false),
            #[cfg(test)]
            facts: Default::default(),
            #[cfg(test)]
            fault: Cell::new(None),
        }
    }

    fn span(&self, make: impl FnOnce() -> Span) -> Trace<'_> {
        let span = self
            .sink
            .as_ref()
            .and_then(|sink| self.isolate(|| dispatcher::with_default(&sink.dispatch, make)));
        Trace { adapter: self, span, finished: Cell::new(false) }
    }

    pub(super) fn request(&self, operation: Operation, target: Option<Declared>) -> Trace<'_> {
        self.span(|| {
            macro_rules! request {
                ($name:literal) => {info_span!(target: "gesta", $name, gesta.target = target.map_or("unknown", Declared::name), gesta.outcome = Empty)};
            }
            match operation {
                Operation::Command => request!("gesta.command"),
                Operation::Record => request!("gesta.record"),
                Operation::Decision => request!("gesta.decision"),
                Operation::Read => request!("gesta.read"),
                Operation::ReadAfter => request!("gesta.read_after"),
                Operation::Projected => request!("gesta.projected"),
                Operation::Watch => request!("gesta.watch"),
                _ => Span::none(),
            }
        })
    }

    pub(crate) fn activity(&self, name: &'static str) -> Trace<'_> {
        self.span(|| info_span!(target: "gesta", "gesta.activity", otel.name = name, gesta.outcome = Empty))
    }

    pub(crate) fn replay(&self) -> Option<ReplaySpan> {
        let sink = self.sink.as_ref()?;
        self.isolate(|| {
            dispatcher::with_default(&sink.dispatch, || {
                ReplaySpan(std::cell::RefCell::new(Some(
                    info_span!(target: "gesta", "gesta.watch.replay", gesta.outcome = Empty),
                )))
            })
        })
    }

    pub(crate) fn transaction(&self) -> Trace<'_> {
        self.span(|| info_span!(target: "gesta", "gesta.object.transaction", otel.name = Empty, gesta.object.kind = Empty, gesta.outcome = Empty, gesta.events = Empty, gesta.bytes = Empty))
    }

    pub(crate) fn alarm(&self) -> Trace<'_> {
        self.span(
            || info_span!(target: "gesta", parent: None, "gesta.alarm", gesta.outcome = Empty),
        )
    }

    pub(crate) fn drain(&self) -> Trace<'_> {
        self.span(|| info_span!(target: "gesta", "gesta.outbox.drain", gesta.outcome = Empty))
    }

    pub(crate) fn delivery(&self, lane: &Lane, model: &Model) -> Trace<'_> {
        self.span(|| {
            let target = observe::Lane::classify(model, &lane.target);
            info_span!(target: "gesta", "gesta.delivery", gesta.lane.family = signals::lane_family(target.family), gesta.entries = lane.items.len(), gesta.outcome = Empty)
        })
    }

    pub(super) fn projection(&self, lane: &Lane, model: &Model, entries: usize) -> Trace<'_> {
        self.span(|| {
            let target = observe::Lane::classify(model, &lane.target);
            info_span!(target: "gesta", "gesta.projection.write", gesta.lane.family = signals::lane_family(target.family), gesta.projection = target.projection.map(Declared::name), gesta.entries = entries, gesta.outcome = Empty)
        })
    }

    pub(crate) async fn pass<T>(&self, work: impl Future<Output = T>) -> T {
        if self.sink.is_none() {
            return work.await;
        }
        signals::pass(work).await
    }
}

pub(crate) struct Trace<'a> {
    adapter: &'a Adapter,
    span: Option<Span>,
    finished: Cell<bool>,
}

impl Trace<'_> {
    pub(crate) fn outcome(&self, outcome: Outcome) {
        if self.finished.replace(true) {
            return;
        }
        if let Some(span) = &self.span {
            self.adapter.isolate(|| span.record("gesta.outcome", signals::outcome(outcome)));
        }
    }

    pub(crate) fn transaction_fact(&self, fact: Fact) {
        let Some(span) = &self.span else { return };
        match fact {
            Fact::Write { kind, .. } => {
                span.record("otel.name", "gesta.object.commit")
                    .record("gesta.object.kind", signals::object_kind(kind));
            }
            Fact::Commit { events, bytes, .. } => {
                span.record("gesta.events", events).record("gesta.bytes", bytes);
            }
            Fact::Progress { job, outcome, .. } => {
                span.record("otel.name", job.span());
                self.outcome(outcome);
            }
            Fact::Dispatch { kind, .. } => {
                use gesta_host::observe::LocalKind;
                let name = match kind {
                    LocalKind::Timer => "gesta.timer",
                    LocalKind::SagaOutcome => "gesta.saga.step",
                    _ => return,
                };
                span.record("otel.name", name);
            }
            _ => {}
        }
    }

    // No unwind boundary contains application work. Restore the subscriber and span on
    // Pending as well as Ready, before another lane can poll on this thread.
    pub(crate) async fn during<T>(&self, work: impl Future<Output = T>) -> T {
        let (Some(span), Some(sink)) = (&self.span, &self.adapter.sink) else { return work.await };
        let mut work = pin!(work);
        poll_fn(|cx| {
            let _dispatch = dispatcher::set_default(&sink.dispatch);
            let _entered = self.adapter.isolate(|| Exit(Some(span.enter()), &sink.failed));
            work.as_mut().poll(cx)
        })
        .await
    }
}

// A replay can cross alarm passes. It owns no host reference and is never entered
// while waiting for the next page.
pub(crate) struct ReplaySpan(std::cell::RefCell<Option<Span>>);

impl ReplaySpan {
    pub(crate) fn outcome(&self, outcome: Outcome) {
        if let Some(span) = self.0.take() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                span.record("gesta.outcome", signals::outcome(outcome));
            }));
            let _ = catch_unwind(AssertUnwindSafe(|| drop(span)));
        }
    }
}

impl Drop for ReplaySpan {
    fn drop(&mut self) {
        self.outcome(Outcome::Cancelled);
    }
}

struct Exit<'a>(Option<tracing::span::Entered<'a>>, &'a Cell<bool>);
impl Drop for Exit<'_> {
    fn drop(&mut self) {
        if catch_unwind(AssertUnwindSafe(|| drop(self.0.take()))).is_err() {
            self.1.set(true);
        }
    }
}

impl Drop for Trace<'_> {
    fn drop(&mut self) {
        if !self.finished.get() {
            self.outcome(Outcome::Cancelled);
        }
        if catch_unwind(AssertUnwindSafe(|| drop(self.span.take()))).is_err()
            && let Some(sink) = &self.adapter.sink
        {
            sink.failed.set(true);
        }
    }
}
