use super::{Change, EntryClass, Fact, LocalKind, Metric, Outcome, Warning};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum AlarmPhase {
    Claim,
    Drain,
    Background,
    Handoff,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CloseReason {
    Client,
    Reauthorize,
    SlowReader,
    Failure,
}

impl CloseReason {
    /// Classify a socket close without retaining the peer's code or reason text.
    pub fn watch(code: u16) -> Self {
        match code {
            crate::watch::REAUTHORIZE => Self::Reauthorize,
            crate::watch::FAILED | crate::watch::LOST => Self::Failure,
            _ => Self::Client,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Signal {
    Log,
    Trace,
    Metric,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Loss {
    QueueFull,
    ExportFailed,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub enum Value {
    Integer(u64),
    Seconds(f64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Level {
    Info,
    Warn,
    Error,
}

impl Fact {
    /// Only measurements, never trace sampling or logging, pass through this visitor.
    /// Durations enter as `Duration` and leave in the unit of the instrument.
    pub fn measurements(&self, mut emit: impl FnMut(Metric, Value)) {
        use Metric::*;
        use Value::*;
        match *self {
            Self::Drain { .. }
            | Self::PrepareConflict
            | Self::RefoldSchedule { .. }
            | Self::WaitExpired(_) => {}
            Self::Operation { elapsed, .. } => {
                emit(OperationCount, Integer(1));
                emit(OperationDuration, Seconds(elapsed.as_secs_f64()));
            }
            Self::Write { elapsed, .. } => emit(CommitDuration, Seconds(elapsed.as_secs_f64())),
            Self::Commit { events, bytes, .. } => {
                if events > 0 {
                    emit(EventAppended, Integer(events));
                }
                if let Some(bytes) = bytes {
                    emit(CommitSize, Integer(bytes));
                }
            }
            Self::Attempts { count, .. } => emit(DecisionAttempts, Integer(count.into())),
            Self::Alarm { elapsed, lateness, .. } => {
                emit(AlarmDuration, Seconds(elapsed.as_secs_f64()));
                if let Some(delay) = lateness {
                    emit(AlarmLateness, Seconds(delay.as_secs_f64()));
                }
            }
            Self::AlarmFailure(_) => emit(AlarmFailure, Integer(1)),
            Self::Send { elapsed, entries, .. } => {
                emit(DeliveryDuration, Seconds(elapsed.as_secs_f64()));
                emit(DeliveryBatchSize, Integer(entries as u64));
            }
            Self::Entries { count, .. } => emit(DeliveryEntries, Integer(count as u64)),
            Self::Remaining(count) => emit(OutboxRemaining, Integer(count)),
            Self::OutboxLateness { delay, .. } => {
                emit(OutboxLateness, Seconds(delay.as_secs_f64()))
            }
            Self::Transition { change, .. } => {
                emit(LaneTransition, Integer(1));
                if let Change::Recovered { elapsed } = change {
                    emit(OutageDuration, Seconds(elapsed as f64 / 1000.0));
                }
            }
            Self::Warning { count, .. } => emit(ProtocolWarning, Integer(count as u64)),
            Self::ErasureRefused { .. } => emit(ErasureRefused, Integer(1)),
            Self::Local { .. } => emit(LocalStep, Integer(1)),
            Self::Dispatch { kind, delay, original_deadline } => {
                emit(LocalLateness, Seconds(delay.as_secs_f64()));
                if kind == LocalKind::Timer && original_deadline {
                    emit(TimerLateness, Seconds(delay.as_secs_f64()));
                }
            }
            Self::Progress { elapsed, items, .. } => {
                emit(JobDuration, Seconds(elapsed.as_secs_f64()));
                if let Some(items) = items {
                    emit(JobItems, Integer(items));
                }
            }
            Self::StorageSize(bytes) => emit(StorageSize, Integer(bytes)),
            Self::StorageRefused => emit(StorageRefused, Integer(1)),
            Self::WorkerRows { rows, alarms } => {
                emit(StorageRowsWritten, Integer(rows));
                emit(StorageAlarmsSet, Integer(alarms));
            }
            Self::WatchReplay { elapsed, .. } => {
                emit(WatchReplayDuration, Seconds(elapsed.as_secs_f64()))
            }
            Self::WatchClose(_) => emit(WatchClose, Integer(1)),
            Self::Dropped { count, .. } => emit(TelemetryDropped, Integer(count)),
        }
    }

    pub fn log(&self) -> Option<(Level, &'static str)> {
        use Level::*;
        Some(match self {
            Self::Transition { change, .. } => match change {
                Change::BreakerOpened => (Error, "gesta.breaker.opened"),
                Change::BreakerClosed => (Info, "gesta.breaker.closed"),
                Change::Stopped => (Error, "gesta.lane.stopped"),
                Change::Resumed => (Info, "gesta.lane.resumed"),
                Change::Outage { .. } => (Warn, "gesta.dependency.outage"),
                Change::Recovered { .. } => (Info, "gesta.dependency.recovered"),
            },
            Self::Entries { class: EntryClass::Dead, .. }
            | Self::Local { outcome: Outcome::Dead, .. } => (Error, "gesta.delivery.dead_lettered"),
            Self::ErasureRefused { .. } => (Error, "gesta.erasure.refused"),
            Self::AlarmFailure(_) => (Error, "gesta.alarm.failed"),
            Self::StorageRefused => (Error, "gesta.storage.full"),
            Self::Warning { kind: Warning::RepairedSchema, .. } => (Error, "gesta.schema.repaired"),
            Self::Warning { .. } => (Warn, "gesta.protocol.warning"),
            _ => return None,
        })
    }
}
