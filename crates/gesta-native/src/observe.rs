//! One adapter per stage. Keep instrumentation unwind
//! boundaries separate from the futures, transactions and callbacks doing the actual work.
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    time::{Duration, Instant},
};

use gesta_host::{
    HostError, Lane,
    observe::{self, Declared, Fact, Operation, Outcome, Scope},
};

use crate::Native;

#[cfg(feature = "telemetry")]
mod signals;
#[cfg(feature = "telemetry")]
mod spans;
#[cfg(feature = "telemetry")]
pub(crate) use spans::ReplaySpan;

#[derive(Default)]
pub(crate) struct Adapter {
    #[cfg(feature = "telemetry")]
    sink: Option<Box<spans::Sink>>,
    #[cfg(test)]
    enabled: std::cell::Cell<bool>,
    #[cfg(test)]
    facts: std::cell::RefCell<Vec<Fact>>,
    #[cfg(test)]
    pub fault: std::cell::Cell<Option<Fault>>,
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    Begin,
    Commit,
    Close,
}

impl Adapter {
    #[cfg(test)]
    pub fn capture(&self) {
        self.enabled.set(true);
    }

    #[cfg(test)]
    pub fn take(&self) -> Vec<Fact> {
        self.facts.take()
    }

    #[inline]
    pub fn enabled(&self) -> bool {
        #[cfg(feature = "telemetry")]
        if let Some(sink) = &self.sink {
            return !sink.failed.get();
        }
        #[cfg(test)]
        return self.enabled.get();
        #[cfg(not(test))]
        false
    }

    #[inline]
    pub fn isolate<T>(&self, observe: impl FnOnce() -> T) -> Option<T> {
        if !self.enabled() {
            return None;
        }
        let result = catch_unwind(AssertUnwindSafe(observe));
        if result.is_err() {
            #[cfg(test)]
            self.enabled.set(false);
            #[cfg(feature = "telemetry")]
            if let Some(sink) = &self.sink {
                sink.failed.set(true);
                signals::discard_pass();
            }
        }
        result.ok()
    }

    pub fn emit(&self, _fact: Fact) {
        #[cfg(feature = "telemetry")]
        if let Some(sink) = &self.sink {
            self.isolate(|| {
                tracing::dispatcher::with_default(&sink.dispatch, || sink.signals.emit(_fact))
            });
        }
        #[cfg(test)]
        self.isolate(|| {
            if matches!(
                (self.fault.get(), _fact),
                (Some(Fault::Commit), Fact::Commit { .. })
                    | (Some(Fault::Close), Fact::Operation { .. })
            ) {
                panic!("injected recording failure");
            }
            let mut facts = self.facts.borrow_mut();
            if facts.len() < 2048 {
                facts.push(_fact);
            }
        });
    }

    pub fn start(&self) -> Option<Instant> {
        self.isolate(|| {
            #[cfg(test)]
            if self.fault.get() == Some(Fault::Begin) {
                panic!("injected scope failure");
            }
            Instant::now()
        })
    }

    fn scope(
        &self,
        fact: impl FnOnce(Duration, Outcome) -> Fact,
    ) -> Option<Scope<impl FnOnce(Outcome)>> {
        let start = self.start()?;
        Some(Scope::begin(move |outcome| {
            self.isolate(|| self.emit(fact(start.elapsed(), outcome)));
        }))
    }

    pub async fn serve<T>(
        &self,
        operation: Operation,
        target: impl FnOnce() -> Option<Declared>,
        call: impl Future<Output = Result<T, HostError>>,
        classify: impl FnOnce(&T) -> Outcome,
    ) -> Result<T, HostError> {
        let Some(start) = self.start() else { return call.await };
        let target = self.isolate(target).flatten();
        #[cfg(feature = "telemetry")]
        let span = self.request(operation, target);
        let scope = Scope::begin(|outcome| {
            self.emit(Fact::Operation { operation, target, elapsed: start.elapsed(), outcome });
            #[cfg(feature = "telemetry")]
            span.outcome(outcome);
        });
        #[cfg(feature = "telemetry")]
        let call = span.during(call);
        let result = call.await;
        self.isolate(|| scope.finish(result.as_ref().map_or_else(Outcome::error, classify)));
        result
    }
}

impl Native {
    pub(crate) fn batch(&self, lane: &Lane, entries: usize) -> Option<Scope<impl FnOnce(Outcome)>> {
        #[cfg(feature = "telemetry")]
        let span = self.telemetry.projection(lane, &self.model, entries);
        self.telemetry.scope(move |elapsed, outcome| {
            #[cfg(feature = "telemetry")]
            span.outcome(outcome);
            Fact::Send {
                lane: observe::Lane::classify(&self.model, &lane.target),
                entries,
                elapsed,
                outcome,
            }
        })
    }
}
