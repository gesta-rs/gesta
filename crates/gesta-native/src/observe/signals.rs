//! The host owns the catalogue and measurement rules. Cardinality is a provider-wide
//! limit: configure it on the SDK streams, not on individual stage handles.
use std::collections::HashMap;

use gesta_host::observe::{Declared, Fact, Metric, MetricKind, Producer, Value};
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, Meter},
};

mod labels;
mod logs;

pub(super) use labels::{job_family, lane_family, local_kind, object_kind, operation, outcome};
pub(super) use logs::{discard_pass, pass};

pub(super) struct Signals {
    instruments: HashMap<Metric, Instrument>,
}

enum Instrument {
    Counter(Counter<u64>),
    Integer(Histogram<u64>),
    Seconds(Histogram<f64>),
}

impl Signals {
    pub(super) fn new(meter: Meter) -> Self {
        let mut instruments = HashMap::with_capacity(Metric::ALL.len());
        for &metric in Metric::ALL {
            let spec = metric.spec();
            if spec.producer == Producer::WorkerRowCount {
                continue;
            }
            let instrument = match (spec.kind, spec.unit) {
                (MetricKind::Counter, _) => {
                    Instrument::Counter(meter.u64_counter(spec.name).with_unit(spec.unit).build())
                }
                (MetricKind::Histogram, "s") => Instrument::Seconds(
                    meter
                        .f64_histogram(spec.name)
                        .with_unit(spec.unit)
                        .with_boundaries(spec.buckets.to_vec())
                        .build(),
                ),
                (MetricKind::Histogram, _) => Instrument::Integer(
                    meter
                        .u64_histogram(spec.name)
                        .with_unit(spec.unit)
                        .with_boundaries(spec.buckets.to_vec())
                        .build(),
                ),
                _ => continue,
            };
            instruments.insert(metric, instrument);
        }
        Self { instruments }
    }

    pub(super) fn emit(&self, fact: Fact) {
        fact.measurements(|metric, value| {
            if let Some(instrument) = self.instruments.get(&metric) {
                attributes(fact, metric, |attrs| match (instrument, value) {
                    (Instrument::Counter(c), Value::Integer(n)) => c.add(n, attrs),
                    (Instrument::Integer(h), Value::Integer(n)) => h.record(n, attrs),
                    (Instrument::Seconds(h), Value::Seconds(s)) => h.record(s, attrs),
                    _ => debug_assert!(false, "measurement type mismatch for {metric:?}"),
                });
            }
        });
        logs::emit(fact);
    }
}

fn attributes(fact: Fact, metric: Metric, record: impl FnOnce(&[KeyValue])) {
    use KeyValue as Kv;
    let result = |value| Kv::new("gesta.outcome", outcome(value));
    let family = |value| Kv::new("gesta.lane.family", lane_family(value));
    let projection = |value| Kv::new("gesta.projection", value);
    let object = |value| Kv::new("gesta.object.kind", object_kind(value));
    let local = |value| Kv::new("gesta.local.kind", local_kind(value));
    match fact {
        Fact::Operation { operation: op, target, outcome, .. } => record(&[
            Kv::new("gesta.operation", operation(op)),
            Kv::new("gesta.target", target.map_or("unknown", Declared::name)),
            result(outcome),
        ]),
        Fact::Write { kind, outcome, .. } => record(&[object(kind), result(outcome)]),
        Fact::Commit { kind, .. } => record(&[object(kind)]),
        Fact::Attempts { recovery, .. } => record(&[Kv::new("gesta.recovery", recovery)]),
        Fact::Alarm { .. } if metric == Metric::AlarmLateness => record(&[]),
        Fact::Alarm { outcome, .. } | Fact::WatchReplay { outcome, .. } => {
            record(&[result(outcome)])
        }
        Fact::AlarmFailure(phase) => record(&[Kv::new("gesta.phase", labels::phase(phase))]),
        Fact::Send { lane, outcome, .. } => {
            let family = family(lane.family);
            match labels::projection(lane) {
                Some(name) => record(&[family, projection(name), result(outcome)]),
                None => record(&[family, result(outcome)]),
            }
        }
        Fact::Entries { class, .. } => {
            record(&[Kv::new("gesta.entry.class", labels::entry(class))])
        }
        Fact::Remaining(_) | Fact::StorageSize(_) => record(&[]),
        Fact::OutboxLateness { family: lane, .. } => record(&[family(lane)]),
        Fact::Transition { lane, change, action } => {
            let family = family(lane.family);
            let name = labels::projection(lane).map(projection);
            if metric == Metric::OutageDuration {
                return match name {
                    Some(name) => record(&[family, name]),
                    None => record(&[family]),
                };
            }
            let change = Kv::new("gesta.transition", labels::transition(change));
            let action = action.map(|a| Kv::new("gesta.action", labels::action(a)));
            match (name, action) {
                (Some(name), Some(action)) => record(&[family, name, change, action]),
                (Some(name), None) => record(&[family, name, change]),
                (None, Some(action)) => record(&[family, change, action]),
                (None, None) => record(&[family, change]),
            }
        }
        Fact::ErasureRefused { projection: name, delete } => record(&[
            projection(name.map_or("unknown", Declared::name)),
            Kv::new("gesta.erasure.class", labels::erasure(delete)),
        ]),
        Fact::Warning { kind, .. } => record(&[Kv::new("gesta.warning", labels::warning(kind))]),
        Fact::Local { kind, outcome } => record(&[local(kind), result(outcome)]),
        Fact::Dispatch { .. } if metric == Metric::TimerLateness => record(&[]),
        Fact::Dispatch { kind, .. } => record(&[local(kind)]),
        Fact::Progress { job, outcome, .. } => {
            record(&[Kv::new("gesta.job.family", job_family(job)), result(outcome)])
        }
        Fact::StorageRefused => record(&[Kv::new("gesta.refusal", "full")]),
        Fact::WatchClose(reason) => {
            record(&[Kv::new("gesta.reason", labels::close_reason(reason))])
        }
        Fact::Dropped { signal, reason, .. } => record(&[
            Kv::new("gesta.signal", labels::signal(signal)),
            Kv::new("gesta.reason", labels::loss(reason)),
        ]),
        _ => debug_assert!(false, "missing attributes for {metric:?}"),
    }
}
