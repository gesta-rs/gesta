use gesta_core::ObjectKind;
use gesta_host::{
    Change, Resume,
    driver::Job,
    observe::{
        AlarmPhase, CloseReason, Declared, EntryClass, Lane, LaneFamily, LocalKind, Loss,
        Operation, Outcome, Signal, Warning,
    },
};

pub(in crate::observe) fn operation(value: Operation) -> &'static str {
    value.span().strip_prefix("gesta.").unwrap_or("unknown")
}

pub(in crate::observe) fn outcome(value: Outcome) -> &'static str {
    match value {
        Outcome::Succeeded => "succeeded",
        Outcome::Accepted => "accepted",
        Outcome::Duplicate => "duplicate",
        Outcome::Rejected => "rejected",
        Outcome::IdReused => "id_reused",
        Outcome::Invalid => "invalid",
        Outcome::Conflict => "conflict",
        Outcome::Pending => "pending",
        Outcome::Unavailable => "unavailable",
        Outcome::Failed => "failed",
        Outcome::Cancelled => "cancelled",
        Outcome::CaughtUp => "caught_up",
        Outcome::NotCaughtUp => "not_caught_up",
        Outcome::Overflow => "overflow",
        Outcome::Deferred => "deferred",
        Outcome::Retrying => "retrying",
        Outcome::Dead => "dead",
        _ => "unknown",
    }
}

pub(in crate::observe) fn object_kind(value: ObjectKind) -> &'static str {
    match value {
        ObjectKind::Aggregate => "aggregate",
        ObjectKind::View => "view",
        ObjectKind::Policy => "policy",
        ObjectKind::Directory => "directory",
        ObjectKind::Run => "run",
        ObjectKind::Saga => "saga",
        ObjectKind::Key => "key",
        ObjectKind::Projection => "projection",
        ObjectKind::Part => "part",
        ObjectKind::Relay => "relay",
    }
}

pub(in crate::observe) fn lane_family(value: LaneFamily) -> &'static str {
    match value {
        LaneFamily::Object => "object",
        LaneFamily::Sqlite => "sqlite",
        LaneFamily::Postgres => "postgres",
        LaneFamily::Sink => "sink",
        LaneFamily::Keeper => "keeper",
        LaneFamily::Queue => "queue",
        LaneFamily::Decision => "decision",
        _ => "unknown",
    }
}

pub(super) fn projection(lane: Lane) -> Option<&'static str> {
    // SQL bindings may serve multiple projections. Only sinks name one directly.
    lane.projection.map(Declared::name).or((lane.family == LaneFamily::Sink).then_some("unknown"))
}

pub(super) fn transition(change: Change) -> &'static str {
    match change {
        Change::Outage { .. } => "outage",
        Change::Recovered { .. } => "recovered",
        Change::BreakerOpened => "breaker_opened",
        Change::BreakerClosed => "breaker_closed",
        Change::Stopped => "stopped",
        Change::Resumed => "resumed",
    }
}

pub(super) fn action(value: Resume) -> &'static str {
    match value {
        Resume::Replay => "replay",
        Resume::Skip => "skip",
    }
}

pub(super) fn entry(value: EntryClass) -> &'static str {
    match value {
        EntryClass::Delivered => "delivered",
        EntryClass::Retrying => "retrying",
        EntryClass::Deferred => "deferred",
        EntryClass::Unavailable => "unavailable",
        EntryClass::Held => "held",
        EntryClass::Dead => "dead",
        _ => "unknown",
    }
}

pub(super) fn erasure(delete: bool) -> &'static str {
    if delete { "delete" } else { "rewrite" }
}

pub(super) fn warning(value: Warning) -> &'static str {
    match value {
        Warning::DroppedMarks => "dropped_marks",
        Warning::ParkExpired => "park_expired",
        Warning::OversizedParts => "oversized_parts",
        Warning::UndecidedRecall => "undecided_recall",
        Warning::RefusedView => "refused_view",
        Warning::RepairedSchema => "repaired_schema",
        _ => "unknown",
    }
}

pub(in crate::observe) fn local_kind(value: LocalKind) -> &'static str {
    match value {
        LocalKind::Timer => "timer",
        LocalKind::SagaOutcome => "saga_outcome",
        _ => "unknown",
    }
}

pub(in crate::observe) fn job_family(value: Job) -> &'static str {
    match value {
        Job::Local => "local",
        Job::Decisions => "decisions",
        Job::Refold => "refold",
        Job::Discover => "discover",
        Job::Merge => "merge",
        Job::Archive => "archive",
        Job::Rewrite => "rewrite",
        Job::Compact => "compact",
        Job::Garbage => "garbage",
        Job::Followers => "followers",
        Job::Watch => "watch",
    }
}

pub(super) fn phase(value: AlarmPhase) -> &'static str {
    match value {
        AlarmPhase::Claim => "claim",
        AlarmPhase::Drain => "drain",
        AlarmPhase::Background => "background",
        AlarmPhase::Handoff => "handoff",
        _ => "unknown",
    }
}

pub(super) fn close_reason(value: CloseReason) -> &'static str {
    match value {
        CloseReason::Client => "client",
        CloseReason::Reauthorize => "reauthorize",
        CloseReason::SlowReader => "slow_reader",
        CloseReason::Failure => "failure",
        _ => "unknown",
    }
}

pub(super) fn signal(value: Signal) -> &'static str {
    match value {
        Signal::Log => "log",
        Signal::Trace => "trace",
        Signal::Metric => "metric",
        _ => "unknown",
    }
}

pub(super) fn loss(value: Loss) -> &'static str {
    match value {
        Loss::QueueFull => "queue_full",
        Loss::ExportFailed => "export_failed",
        _ => "unknown",
    }
}
