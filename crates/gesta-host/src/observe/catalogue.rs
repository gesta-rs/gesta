//! Instrument definitions shared by recorders and exporters. A missing measurement
//! never supplies a zero sample. The omission rules also exclude ineligible work.

/// Per instrument and provider, including one reserved overflow set.
pub const METRIC_ATTRIBUTE_SET_LIMIT: usize = 256;

const SECONDS: &[f64] = &[
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0, 900.0,
];
const COUNTS: &[f64] =
    &[0.0, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0, 4096.0];
const BYTES: &[f64] = &[
    256.0,
    1024.0,
    4096.0,
    16_384.0,
    65_536.0,
    262_144.0,
    1_048_576.0,
    4_194_304.0,
    16_777_216.0,
    67_108_864.0,
    268_435_456.0,
    1_073_741_824.0,
    4_294_967_296.0,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MetricKind {
    Counter,
    Histogram,
}

/// The boundary that owns a measurement, even if a later operation fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Producer {
    ServingCall,
    WriteTransaction,
    CommittedAppend,
    PrimaryDecision,
    AlarmPass,
    TransportCall,
    CommittedDrain,
    DrainPlan,
    /// Includes committed administrative resumes as well as drain changes.
    CommittedLaneChange,
    CommittedWarnings,
    LocalCompletion,
    LocalDispatch,
    ActiveJobStep,
    BudgetCheck,
    /// A refusal survives rollback of the transaction.
    TransactionResult,
    WorkerRowCount,
    WatchReplay,
    WatchClose,
    LossDiagnostics,
}

/// Only target types and projections admit declared names. Other values are finite classes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Dimension {
    Operation,
    Target,
    Outcome,
    ObjectKind,
    Recovery,
    Phase,
    LaneFamily,
    Projection,
    EntryClass,
    Transition,
    Action,
    Warning,
    ErasureClass,
    LocalKind,
    JobFamily,
    Refusal,
    Reason,
    Signal,
}

/// When to omit a sample at its producer. Unsupported measurements are always omitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Omission {
    /// Record every occurrence at the stated boundary, including cancellation.
    None,
    ReadOnly,
    RolledBackOrUnmeasured,
    /// Excludes copies, rewrites, refolds and roll-ups.
    NoNewDomainEvents,
    /// Only primary invocations, including recovery, can report attempts.
    UnknownAttempts,
    UnknownDeadline,
    NoFailure,
    NoSend,
    /// No committed completion. A completed lap with zero remaining still counts.
    IncompleteLap,
    /// Exclude local heads and any head withheld from the plan.
    NotAdmitted,
    NoChange,
    /// Only the elapsed time on a committed recovery qualifies.
    NoRecovery,
    NoAffectedItems,
    NoRefusedErasure,
    /// Missing and idle steps do not count. Retry and dead require committed completion.
    NoLocalStep,
    /// Requires a due timer with its original deadline and no recorded failure or deferral.
    NotOriginalTimer,
    IdleProbe,
    IdleOrUnknownItems,
    NoBudgetSample,
    NoStorageRefusal,
    NotWorker,
    /// Only discarded records with known counts and a healthy independent metric path.
    /// Never count unsampled traces, truncated summary samples or an abandoned batch of unknown size.
    NoIndependentLossCount,
}

#[derive(Debug, PartialEq)]
#[non_exhaustive]
pub struct MetricSpec {
    pub name: &'static str,
    pub kind: MetricKind,
    pub unit: &'static str,
    pub producer: Producer,
    pub dimensions: &'static [Dimension],
    pub omission: Omission,
    /// Inclusive upper bounds. Histograms have one additional implicit overflow bucket.
    pub buckets: &'static [f64],
}

// Generate enumeration and lookup from the same rows, without indexing by discriminant.
macro_rules! catalogue {
    ($($id:ident => $name:literal, $kind:ident, $unit:literal, $bounds:expr,
       $producer:ident, [$($dim:ident),*], $omit:ident;)+) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum Metric {
            $($id,)+
        }

        impl Metric {
            pub const ALL: &'static [Self] = &[$(Self::$id,)+];

            pub const fn spec(self) -> &'static MetricSpec {
                match self {
                    $(Self::$id => &MetricSpec {
                        name: concat!("gesta.", $name),
                        kind: MetricKind::$kind,
                        unit: $unit,
                        producer: Producer::$producer,
                        dimensions: &[$(Dimension::$dim),*],
                        omission: Omission::$omit,
                        buckets: $bounds,
                    },)+
                }
            }
        }
    };
}

catalogue! {
    OperationCount => "operation.count", Counter, "{operation}", &[],
        ServingCall, [Operation, Target, Outcome], None;
    OperationDuration => "operation.duration", Histogram, "s", SECONDS,
        ServingCall, [Operation, Target, Outcome], None;
    CommitDuration => "commit.duration", Histogram, "s", SECONDS,
        WriteTransaction, [ObjectKind, Outcome], ReadOnly;
    CommitSize => "commit.size", Histogram, "By", BYTES,
        WriteTransaction, [ObjectKind], RolledBackOrUnmeasured;
    EventAppended => "event.appended", Counter, "{event}", &[],
        CommittedAppend, [ObjectKind], NoNewDomainEvents;
    DecisionAttempts => "decision.attempts", Histogram, "{attempt}", COUNTS,
        PrimaryDecision, [Recovery], UnknownAttempts;

    AlarmDuration => "alarm.duration", Histogram, "s", SECONDS,
        AlarmPass, [Outcome], None;
    AlarmLateness => "alarm.lateness", Histogram, "s", SECONDS,
        AlarmPass, [], UnknownDeadline;
    AlarmFailure => "alarm.failure", Counter, "{failure}", &[],
        AlarmPass, [Phase], NoFailure;
    DeliveryDuration => "delivery.duration", Histogram, "s", SECONDS,
        TransportCall, [LaneFamily, Projection, Outcome], NoSend;
    DeliveryBatchSize => "delivery.batch.size", Histogram, "{entry}", COUNTS,
        TransportCall, [LaneFamily, Projection, Outcome], NoSend;
    DeliveryEntries => "delivery.entries", Counter, "{entry}", &[],
        CommittedDrain, [EntryClass], IncompleteLap;
    OutboxRemaining => "outbox.remaining", Histogram, "{row}", COUNTS,
        CommittedDrain, [], IncompleteLap;
    OutboxLateness => "outbox.lateness", Histogram, "s", SECONDS,
        DrainPlan, [LaneFamily], NotAdmitted;
    LaneTransition => "lane.transition", Counter, "{transition}", &[],
        CommittedLaneChange, [LaneFamily, Projection, Transition, Action], NoChange;
    OutageDuration => "outage.duration", Histogram, "s", SECONDS,
        CommittedLaneChange, [LaneFamily, Projection], NoRecovery;
    ProtocolWarning => "protocol.warning", Counter, "{item}", &[],
        CommittedWarnings, [Warning], NoAffectedItems;
    ErasureRefused => "erasure.refused", Counter, "{refusal}", &[],
        CommittedDrain, [Projection, ErasureClass], NoRefusedErasure;

    LocalStep => "local.step", Counter, "{step}", &[],
        LocalCompletion, [LocalKind, Outcome], NoLocalStep;
    LocalLateness => "local.lateness", Histogram, "s", SECONDS,
        LocalDispatch, [LocalKind], UnknownDeadline;
    TimerLateness => "timer.lateness", Histogram, "s", SECONDS,
        LocalDispatch, [], NotOriginalTimer;
    JobDuration => "job.duration", Histogram, "s", SECONDS,
        ActiveJobStep, [JobFamily, Outcome], IdleProbe;
    JobItems => "job.items", Counter, "{item}", &[],
        ActiveJobStep, [JobFamily, Outcome], IdleOrUnknownItems;
    StorageSize => "storage.size", Histogram, "By", BYTES,
        BudgetCheck, [], NoBudgetSample;
    StorageRefused => "storage.refused", Counter, "{refusal}", &[],
        TransactionResult, [Refusal], NoStorageRefusal;
    StorageRowsWritten => "storage.rows.written", Counter, "{row}", &[],
        WorkerRowCount, [], NotWorker;
    StorageAlarmsSet => "storage.alarms.set", Counter, "{alarm}", &[],
        WorkerRowCount, [], NotWorker;
    WatchReplayDuration => "watch.replay.duration", Histogram, "s", SECONDS,
        WatchReplay, [Outcome], None;
    WatchClose => "watch.close", Counter, "{close}", &[],
        WatchClose, [Reason], None;
    TelemetryDropped => "telemetry.dropped", Counter, "{record}", &[],
        LossDiagnostics, [Signal, Reason], NoIndependentLossCount;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn instruments_have_unique_names_and_unit_appropriate_boundaries() {
        let mut names = HashSet::new();
        for metric in Metric::ALL {
            let spec = metric.spec();
            assert!(names.insert(spec.name), "duplicate instrument {}", spec.name);
            let bounds = spec.buckets;
            assert!(bounds.iter().all(|b| b.is_finite() && *b >= 0.0));
            assert!(bounds.windows(2).all(|pair| pair[0] < pair[1]));
            match (spec.kind, spec.unit) {
                (MetricKind::Histogram, "s") => assert_eq!(bounds, SECONDS),
                (MetricKind::Histogram, "By") => assert_eq!(bounds, BYTES),
                (kind, unit) => {
                    assert!(unit.starts_with('{') && unit.ends_with('}'));
                    match kind {
                        MetricKind::Histogram => assert_eq!(bounds, COUNTS),
                        MetricKind::Counter => assert!(bounds.is_empty()),
                    }
                }
            }
        }
        assert_eq!(COUNTS.first(), Some(&0.0));
        assert_eq!(BYTES.last(), Some(&4_294_967_296.0));
        assert!(BYTES.windows(2).all(|pair| pair[0] * 4.0 == pair[1]));
    }

    #[test]
    fn aggregate_counts_cannot_inherit_the_last_lane_or_request() {
        assert_eq!(Metric::DeliveryEntries.spec().dimensions, &[Dimension::EntryClass]);
        assert!(Metric::OutboxRemaining.spec().dimensions.is_empty());
        for metric in Metric::ALL {
            let spec = metric.spec();
            if spec.producer == Producer::WorkerRowCount {
                assert!(spec.dimensions.is_empty());
            }
            for (index, dim) in spec.dimensions.iter().enumerate() {
                assert!(!spec.dimensions[..index].contains(dim), "{metric:?}: {dim:?}");
                match dim {
                    Dimension::Target => assert_eq!(spec.producer, Producer::ServingCall),
                    Dimension::Projection => assert!(matches!(
                        metric,
                        Metric::DeliveryDuration
                            | Metric::DeliveryBatchSize
                            | Metric::LaneTransition
                            | Metric::OutageDuration
                            | Metric::ErasureRefused
                    )),
                    Dimension::LaneFamily => assert!(matches!(
                        spec.producer,
                        Producer::TransportCall
                            | Producer::CommittedLaneChange
                            | Producer::DrainPlan
                    )),
                    _ => {}
                }
            }
        }
    }
}
