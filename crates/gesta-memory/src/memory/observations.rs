use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    time::Duration,
};

use gesta_host::{
    DrainSummary, Lane, LaneReport,
    observe::{self, Declared, Fact, Operation, Outcome, Scope},
};

use super::{HostError, Inner, JournalEntry, Memory, MemoryError, Millis, Model};

/// A safe framework observation at the scheduler's virtual time, in milliseconds.
/// Unlike the journal, this never carries an object key, payload, token or error text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Observation {
    pub at: Millis,
    pub fact: Fact,
}

pub(super) type Records = Rc<RefCell<Vec<Observation>>>;

impl Memory {
    /// Start a fresh recording of requests, transactions, deliveries, alarms and protocol
    /// warnings. Disabled by default. The recorder is local to this Memory and does not
    /// participate in scheduling, snapshots or the oracle.
    pub fn with_observations(mut self) -> Self {
        // Existing slots pick up the handle on their next turn. Reset the same
        // allocation so even an orphan returning after an upgrade sees the new run.
        self.inner.get_mut().observations.get_or_insert_default().borrow_mut().clear();
        self
    }

    /// Take the observations since the previous call in emission order. Does not settle
    /// work or enable recording. The journal is independent of this buffer.
    pub fn take_observations(&self) -> Vec<Observation> {
        self.inner.borrow().observations.as_deref().map(RefCell::take).unwrap_or_default()
    }

    pub(super) fn observed<T, E: Failure>(
        &self,
        operation: Operation,
        target: impl FnOnce(&Model) -> Option<Declared>,
        work: impl FnOnce() -> Result<T, E>,
        classify: impl FnOnce(&T) -> Outcome,
    ) -> Result<T, E> {
        let scope = {
            let inner = self.inner.borrow();
            inner.observations.as_ref().map(|_| {
                let start = inner.now;
                let target = target(&inner.model);
                Scope::begin(move |outcome| {
                    let inner = self.inner.borrow();
                    let elapsed = Duration::from_millis(inner.now.saturating_sub(start));
                    inner.record(|_| Fact::Operation { operation, target, outcome, elapsed });
                })
            })
        };
        let result = work();
        if let Some(scope) = scope {
            scope.finish(result.as_ref().map_or_else(Failure::outcome, classify));
        }
        result
    }
}

pub(super) trait Failure {
    fn outcome(&self) -> Outcome;
}

impl Failure for HostError {
    fn outcome(&self) -> Outcome {
        Outcome::error(self)
    }
}

impl Failure for MemoryError {
    fn outcome(&self) -> Outcome {
        match self {
            Self::Host(error) => Outcome::error(error),
            Self::Database { .. } | Self::NotSettling(_) => Outcome::Failed,
        }
    }
}

impl Inner {
    pub(super) fn record(&self, fact: impl FnOnce(&Model) -> Fact) {
        if let Some(records) = &self.observations {
            records.borrow_mut().push(Observation { at: self.now, fact: fact(&self.model) });
        }
    }

    pub(super) fn observed_drain(&mut self, name: &str, summary: DrainSummary) {
        if let Some(records) = &self.observations {
            let mut records = records.borrow_mut();
            Fact::drain(&self.model, &summary, |fact| {
                records.push(Observation { at: self.now, fact });
            });
        }
        for dead in summary.dead {
            self.journal.push(JournalEntry::DeadLettered { from: name.to_string(), dead });
        }
    }
}

/// A lane can make several calls, with a lost acknowledgement injected only after
/// the last one. Hold that result until the caller knows what the sender heard.
/// Virtual time does not advance within a synchronous transport call.
pub(super) struct Sends<'a> {
    records: Option<Records>,
    at: Millis,
    model: &'a Model,
    lane: &'a Lane,
    batched: bool,
    last: Cell<Option<(usize, Outcome)>>,
}

impl<'a> Sends<'a> {
    pub(super) fn new(inner: &Inner, model: &'a Model, lane: &'a Lane) -> Self {
        Self {
            records: inner.observations.clone(),
            at: inner.now,
            model,
            lane,
            batched: false,
            last: Cell::new(None),
        }
    }

    pub(super) fn batches(&mut self) -> &Self {
        self.batched = true;
        self
    }

    pub(super) fn begin(&self, entries: usize) -> Option<Scope<impl FnOnce(Outcome) + '_>> {
        let records = self.records.as_ref()?;
        self.flush(records);
        Some(Scope::begin(move |outcome| self.last.set(Some((entries, outcome)))))
    }

    fn flush(&self, records: &Records) {
        if let Some((entries, outcome)) = self.last.take() {
            let lane = observe::Lane::classify(self.model, &self.lane.target);
            let fact = Fact::Send { lane, entries, elapsed: Duration::ZERO, outcome };
            records.borrow_mut().push(Observation { at: self.at, fact });
        }
    }

    pub(super) fn lost_ack(&self) -> LaneReport {
        if let Some((entries, _)) = self.last.get() {
            self.last.set(Some((entries, Outcome::Failed)));
        }
        LaneReport::failed(self.lane, "injected fault: acknowledgement lost", true)
    }

    pub(super) fn finish(self, report: &LaneReport) {
        let Some(records) = &self.records else { return };
        if self.batched {
            self.flush(records);
        } else if let Some(fact) = Fact::send(self.model, self.lane, report, Duration::ZERO) {
            records.borrow_mut().push(Observation { at: self.at, fact });
        }
    }
}
