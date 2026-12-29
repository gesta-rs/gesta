//! Synchronous staging only. The platform owns the commit point and the clock.

use std::time::Duration;

use super::{Failed, Object, TIMER, Warnings};
use crate::{
    HostError,
    driver::Job,
    observe::{Fact, Lane, LaneFamily, LocalKind, Outcome, Warning},
};

#[derive(Default)]
pub(super) struct Pending {
    events: u64,
    bytes: Option<u64>,
    storage: Option<u64>,
    heads: Vec<(LaneFamily, u64)>,
    dispatch: Option<(LocalKind, u64, bool)>,
    local: Option<(LocalKind, Outcome)>,
    job: Option<(Job, Outcome, Option<u64>)>,
    pub(super) refold: bool,
}

// A job may need several transactions and intervening I/O. Mark each active turn only
// after its existing due check. Inline work (e.g. a rewrite in a command) has no job.
impl Object {
    pub(crate) fn job_step(&self, job: Job, outcome: Outcome) {
        if let Some(pending) = self.pending.borrow_mut().as_mut() {
            pending.job = Some((job, outcome, None));
        }
    }

    pub(super) fn job_idle(&self) {
        if let Some(pending) = self.pending.borrow_mut().as_mut() {
            pending.job = None;
        }
    }

    pub(super) fn job_items(&self, count: u64) {
        if let Some(pending) = self.pending.borrow_mut().as_mut()
            && let Some((_, _, items)) = &mut pending.job
        {
            *items = Some(count);
        }
    }

    pub(super) fn job_outcome(&self, result: Outcome) {
        if let Some(pending) = self.pending.borrow_mut().as_mut()
            && let Some((_, outcome, _)) = &mut pending.job
        {
            *outcome = result;
        }
    }
}

impl Pending {
    pub(super) fn appended(&mut self, events: u64, bytes: u64) {
        self.events = self.events.saturating_add(events);
        self.bytes = Some(self.bytes.unwrap_or_default().saturating_add(bytes));
    }

    pub(super) fn budget(&mut self, size: u64) {
        self.storage = Some(size);
    }

    pub(super) fn head(&mut self, object: &Object, lane: &str, delay: u64) {
        self.heads.push((Lane::classify(object.model(), lane).family, delay));
    }

    pub(super) fn dispatch(&mut self, lane: &str, delay: u64, fresh: bool) {
        let kind = local_kind(lane);
        self.dispatch = Some((kind, delay, kind == LocalKind::Timer && fresh));
        self.local = Some((kind, Outcome::Succeeded));
    }

    pub(super) fn failed(&mut self, lane: &str, failure: &Failed) {
        let outcome = match failure {
            Failed::Deferred => Outcome::Deferred,
            Failed::Retrying => Outcome::Retrying,
            Failed::Dead(_) => Outcome::Dead,
            Failed::Unavailable => Outcome::Unavailable,
            Failed::NotErased(_) | Failed::Held => return,
        };
        self.local = Some((local_kind(lane), outcome));
    }
}

fn local_kind(lane: &str) -> LocalKind {
    if lane.starts_with(TIMER) { LocalKind::Timer } else { LocalKind::SagaOutcome }
}

/// One synchronous transaction on a single-writer object. Construct before entering storage.
/// Dropping without a result discards the staged observations, including during unwinding.
#[must_use]
pub struct Transaction<'a> {
    object: &'a Object,
    warnings: Warnings,
    refused: usize,
    healed: bool,
}

impl<'a> Transaction<'a> {
    pub fn begin(object: &'a Object) -> Self {
        object.pending.replace(Some(Pending::default()));
        Self {
            object,
            warnings: object.warnings.get(),
            refused: object.refused.borrow().len(),
            healed: object.healed.get().is_some(),
        }
    }

    /// Finish after SQL and wake registration, before diagnostics take their evidence.
    /// Dispatch and budget checks happened even if no write survived. A local failure's
    /// disposition belongs to its separate completion transaction.
    pub fn finish(
        self,
        wrote: bool,
        error: Option<&HostError>,
        elapsed: Duration,
        mut emit: impl FnMut(Fact),
    ) {
        let object = self.object;
        let Some(pending) = object.pending.take() else { return };
        let kind = object.address().kind;
        let outcome = error.map_or(Outcome::Succeeded, Outcome::error);
        let warnings = object.warnings.get();
        let refused = object.refused.borrow().len().saturating_sub(self.refused);
        let repaired = !self.healed && object.healed.get().is_some();
        let previous = self.warnings;
        drop(self);
        if wrote {
            emit(Fact::Write { kind, outcome, elapsed });
        }
        if pending.refold {
            emit(Fact::RefoldSchedule { outcome });
        }
        if let Some((job, result, items)) = pending.job {
            emit(Fact::Progress {
                job,
                outcome: if error.is_some() { outcome } else { result },
                elapsed,
                items: if error.is_some() { None } else { items },
            });
        }
        if let Some(bytes) = pending.storage {
            emit(Fact::StorageSize(bytes));
        }
        if let Some((kind, delay, original_deadline)) = pending.dispatch {
            emit(Fact::Dispatch { kind, delay: Duration::from_millis(delay), original_deadline });
        }
        if let Some(error) = error {
            if matches!(error, HostError::StorageFull { .. }) {
                emit(Fact::StorageRefused);
            }
            return;
        }
        if pending.bytes.is_some() {
            emit(Fact::Commit { kind, events: pending.events, bytes: pending.bytes });
        }
        for (family, delay) in pending.heads {
            emit(Fact::OutboxLateness { family, delay: Duration::from_millis(delay) });
        }
        if let Some((kind, outcome)) = pending.local {
            emit(Fact::Local { kind, outcome });
        }
        if repaired {
            emit(Fact::Warning { kind: Warning::RepairedSchema, count: 1 });
        }
        // Memory may journal several commits together. Leave its destructive reads intact.
        Fact::warnings(
            Warnings {
                dropped_marks: warnings.dropped_marks.saturating_sub(previous.dropped_marks),
                oversized_parts: warnings.oversized_parts.saturating_sub(previous.oversized_parts),
                overdue: warnings.overdue.saturating_sub(previous.overdue),
                undecided: warnings.undecided.saturating_sub(previous.undecided),
            },
            refused,
            emit,
        );
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        self.object.pending.take();
    }
}
