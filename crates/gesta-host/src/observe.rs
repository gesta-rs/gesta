//! Post-transaction facts shared by the platform adapters. Only declared names cross this
//! boundary. A transport result and a committed drain are separate observations.

use std::time::Duration;

use gesta_core::{Address, DELETE_REWRITE, Model, ObjectKind};

use crate::{Change, CommandResponse, DrainSummary, HostError, LaneChange, Resume, Warnings};

mod catalogue;
mod signals;
#[cfg(test)]
mod tests;
pub use crate::object::observation::Transaction;
pub use catalogue::*;
pub use signals::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Operation {
    Record,
    Command,
    Decision,
    Read,
    ReadAfter,
    Projected,
    Watch,
}

impl Operation {
    pub fn span(self) -> &'static str {
        match self {
            Self::Command => "gesta.command",
            Self::Record => "gesta.record",
            Self::Decision => "gesta.decision",
            Self::Read => "gesta.read",
            Self::ReadAfter => "gesta.read_after",
            Self::Projected => "gesta.projected",
            Self::Watch => "gesta.watch",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    Succeeded,
    Accepted,
    Duplicate,
    Rejected,
    IdReused,
    Invalid,
    Conflict,
    Pending,
    Unavailable,
    Failed,
    Cancelled,
    CaughtUp,
    NotCaughtUp,
    Overflow,
    Deferred,
    Retrying,
    Dead,
}

impl Outcome {
    /// Transport result of one relay push or partition report.
    pub fn follower(sent: &crate::follow::Sent) -> Self {
        match sent {
            crate::follow::Sent::Told { .. } => Self::Succeeded,
            crate::follow::Sent::Failed { retryable: true } => Self::Unavailable,
            crate::follow::Sent::Failed { retryable: false } => Self::Rejected,
        }
    }

    pub fn error(error: &HostError) -> Self {
        match error {
            HostError::CommandIdReused { .. } => Self::IdReused,
            HostError::Pending { .. } => Self::Pending,
            HostError::Contended { .. } => Self::Conflict,
            _ => match error.status() {
                409 => Self::Conflict,
                400..=499 => Self::Invalid,
                503 | 507 => Self::Unavailable,
                _ => Self::Failed,
            },
        }
    }

    pub fn command(response: &CommandResponse) -> Self {
        match response {
            CommandResponse::Accepted { receipt } if receipt.duplicate => Self::Duplicate,
            CommandResponse::Accepted { .. } => Self::Accepted,
            CommandResponse::Rejected { .. } => Self::Rejected,
            CommandResponse::CommandIdReused { .. } => Self::IdReused,
        }
    }

    pub fn wait(overflow: bool, caught_up: bool) -> Self {
        match (overflow, caught_up) {
            (true, _) => Self::Overflow,
            (_, true) => Self::CaughtUp,
            _ => Self::NotCaughtUp,
        }
    }
}

/// A type name from the model, never the address supplied by a caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Declared(&'static str);

impl Declared {
    pub fn target(model: &Model, address: &Address) -> Option<Self> {
        match address.kind {
            ObjectKind::Aggregate => Self::aggregate(model, &address.name),
            kind => model.consumer(kind, &address.name).map(|kit| Self(kit.name())),
        }
    }

    pub fn aggregate(model: &Model, name: &str) -> Option<Self> {
        model.aggregate(name).map(|kit| Self(kit.name()))
    }

    pub fn decision(model: &Model, name: &str) -> Option<Self> {
        model.decision(name).map(|kit| Self(kit.name()))
    }

    pub fn projection(model: &Model, name: &str) -> Option<Self> {
        model.projections().find(|p| *p == name).map(Self)
    }

    pub fn name(self) -> &'static str {
        self.0
    }
}

/// Own the terminal callback, not a thread-local span guard. A dropped future closes once.
#[must_use]
pub struct Scope<F: FnOnce(Outcome)> {
    close: Option<F>,
}

pub(crate) fn unobserved(_: usize) -> Option<Scope<fn(Outcome)>> {
    None
}

impl<F: FnOnce(Outcome)> Scope<F> {
    pub fn begin(close: F) -> Self {
        Self { close: Some(close) }
    }

    pub fn finish(mut self, outcome: Outcome) {
        if let Some(close) = self.close.take() {
            close(outcome);
        }
    }
}

impl<F: FnOnce(Outcome)> Drop for Scope<F> {
    fn drop(&mut self) {
        if let Some(close) = self.close.take() {
            close(Outcome::Cancelled);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LaneFamily {
    Object,
    Sqlite,
    Postgres,
    Sink,
    Keeper,
    Queue,
    Decision,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Lane {
    pub family: LaneFamily,
    pub projection: Option<Declared>,
}

impl Lane {
    pub fn classify(model: &Model, lane: &str) -> Self {
        let mut projection = None;
        let family = match lane.split_once(':') {
            Some(("sink", name)) => {
                projection = Declared::projection(model, name);
                LaneFamily::Sink
            }
            // SQL lanes name a binding, which can serve several projections.
            Some(("d1", _)) => LaneFamily::Sqlite,
            Some(("pg", _)) => LaneFamily::Postgres,
            Some(("keeper", _)) => LaneFamily::Keeper,
            Some(("queue", _)) => LaneFamily::Queue,
            Some(("decide", _)) => LaneFamily::Decision,
            _ => LaneFamily::Object,
        };
        Self { family, projection }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum EntryClass {
    Delivered,
    Retrying,
    Deferred,
    Unavailable,
    Held,
    Dead,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Warning {
    DroppedMarks,
    ParkExpired,
    OversizedParts,
    UndecidedRecall,
    RefusedView,
    RepairedSchema,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LocalKind {
    Timer,
    SagaOutcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Fact {
    /// One drain lap, including completion. Trace only, not a second alarm sample.
    Drain {
        elapsed: Duration,
        outcome: Outcome,
    },
    PrepareConflict,
    WaitExpired(Operation),
    RefoldSchedule {
        outcome: Outcome,
    },
    Operation {
        operation: Operation,
        target: Option<Declared>,
        outcome: Outcome,
        elapsed: Duration,
    },
    Commit {
        kind: ObjectKind,
        events: u64,
        bytes: Option<u64>,
    },
    Write {
        kind: ObjectKind,
        elapsed: Duration,
        outcome: Outcome,
    },
    Send {
        lane: Lane,
        entries: usize,
        elapsed: Duration,
        outcome: Outcome,
    },
    Entries {
        class: EntryClass,
        count: usize,
    },
    Remaining(u64),
    Transition {
        lane: Lane,
        change: Change,
        action: Option<Resume>,
    },
    ErasureRefused {
        projection: Option<Declared>,
        delete: bool,
    },
    Warning {
        kind: Warning,
        count: usize,
    },
    Local {
        kind: LocalKind,
        outcome: Outcome,
    },
    Progress {
        job: crate::driver::Job,
        outcome: Outcome,
        elapsed: Duration,
        items: Option<u64>,
    },
    Attempts {
        recovery: bool,
        count: u32,
    },
    Alarm {
        outcome: Outcome,
        elapsed: Duration,
        lateness: Option<Duration>,
    },
    AlarmFailure(AlarmPhase),
    OutboxLateness {
        family: LaneFamily,
        delay: Duration,
    },
    Dispatch {
        kind: LocalKind,
        delay: Duration,
        original_deadline: bool,
    },
    StorageSize(u64),
    StorageRefused,
    WorkerRows {
        rows: u64,
        alarms: u64,
    },
    WatchReplay {
        outcome: Outcome,
        elapsed: Duration,
    },
    WatchClose(CloseReason),
    Dropped {
        signal: Signal,
        reason: Loss,
        count: u64,
    },
}

impl Fact {
    /// One addressed call. SQL and handler lanes scope their individual batches instead.
    pub fn send(
        model: &Model,
        lane: &crate::Lane,
        report: &crate::LaneReport,
        elapsed: Duration,
    ) -> Option<Self> {
        if lane.items.is_empty() || (report.dropped_only && report.failure.is_none()) {
            return None;
        }
        let outcome = match &report.failure {
            Some(failure) if failure.unavailable => Outcome::Unavailable,
            Some(failure) if failure.defer.is_some() => Outcome::Deferred,
            Some(failure) if failure.answered => Outcome::Rejected,
            Some(_) => Outcome::Failed,
            None if report.delivered.len() == lane.items.len() => Outcome::Succeeded,
            None => Outcome::Failed,
        };
        let mut target = Lane::classify(model, &lane.target);
        if matches!(
            lane.items.first().map(|item| &item.message),
            Some(gesta_core::Message::Decided { .. })
        ) {
            target.family = LaneFamily::Decision;
        }
        Some(Self::Send { lane: target, entries: lane.items.len(), elapsed, outcome })
    }

    pub fn transition(model: &Model, event: &LaneChange, action: Option<Resume>) -> Self {
        Self::Transition {
            lane: Lane::classify(model, &event.lane),
            change: event.change,
            action: action.filter(|_| event.change == Change::Resumed),
        }
    }

    /// Call only for a committed completion. Empty laps still report the queue depth.
    pub fn drain(model: &Model, summary: &DrainSummary, mut emit: impl FnMut(Self)) {
        use EntryClass::*;
        for (class, count) in [
            (Delivered, summary.delivered),
            (Retrying, summary.retrying),
            (Deferred, summary.deferred),
            (Unavailable, summary.unavailable),
            (Held, summary.held),
            (Dead, summary.dead.len()),
        ] {
            if count != 0 {
                emit(Self::Entries { class, count });
            }
        }
        emit(Self::Remaining(summary.remaining));
        for event in &summary.changes {
            emit(Self::transition(model, event, None));
        }
        for refusal in &summary.not_erased {
            emit(Self::ErasureRefused {
                projection: Declared::projection(model, &refusal.projection),
                delete: refusal.rewrite == DELETE_REWRITE,
            });
        }
    }

    pub fn warnings(warnings: Warnings, refused: usize, mut emit: impl FnMut(Self)) {
        use Warning::*;
        for (kind, count) in [
            (DroppedMarks, warnings.dropped_marks),
            (ParkExpired, warnings.overdue),
            (OversizedParts, warnings.oversized_parts),
            (UndecidedRecall, warnings.undecided),
            (RefusedView, refused),
        ] {
            if count != 0 {
                emit(Self::Warning { kind, count });
            }
        }
    }
}
