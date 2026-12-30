use opentelemetry_proto::tonic::{
    common::v1::{KeyValue, any_value::Value},
    logs::v1::SeverityNumber,
    metrics::v1::{AggregationTemporality, metric::Data, number_data_point},
};

use super::receiver::Records;

pub fn private(bytes: &[u8], dynamic: &[&str]) {
    for marker in ["canary-", "INSERT INTO gesta_events", "Bearer "]
        .into_iter()
        .chain(dynamic.iter().copied())
    {
        assert!(!marker.is_empty());
        assert!(
            !bytes.windows(marker.len()).any(|window| window == marker.as_bytes()),
            "private data escaped into telemetry"
        );
    }
}

fn matches(attributes: &[KeyValue], filter: &[(&str, &str)]) -> bool {
    filter.iter().all(|&(key, expected)| {
        attributes.iter().any(|kv| {
            kv.key == key
                && matches!(kv.value.as_ref().and_then(|v| v.value.as_ref()),
                    Some(Value::StringValue(value)) if value == expected)
        })
    })
}

pub fn check_export(records: &Records, dynamic: &[&str]) {
    assert!(!records.spans.iter().any(|span| span.name == "gesta.object.transaction"));
    assert!(!records.resources.is_empty());
    for resource in &records.resources {
        assert!(matches(
            &resource.attributes,
            &[
                ("service.name", "bank-witness"),
                ("service.version", env!("CARGO_PKG_VERSION")),
                ("deployment.environment.name", "test"),
            ]
        ));
    }
    for metric in &records.metrics {
        let Some(Data::Histogram(histogram)) = &metric.data else { continue };
        let spec = gesta_host::observe::Metric::ALL
            .iter()
            .map(|metric| metric.spec())
            .find(|spec| spec.name == metric.name)
            .expect("unknown histogram");
        assert_eq!(metric.unit, spec.unit);
        for point in &histogram.data_points {
            assert_eq!(point.explicit_bounds, spec.buckets, "{}", metric.name);
            assert_eq!(point.bucket_counts.len(), spec.buckets.len() + 1);
            assert_eq!(point.bucket_counts.iter().sum::<u64>(), point.count);
        }
    }
    // Scan the entire protobuf including resources, scopes, links, events and nested values.
    for batch in &records.wire {
        private(batch, dynamic);
    }
}

// The periodic reader can collect before the final shutdown flush. Never sum snapshots.
fn latest<'a>(records: &'a Records, name: &str) -> &'a Data {
    records
        .metrics
        .iter()
        .rev()
        .find(|m| m.name == name)
        .and_then(|m| m.data.as_ref())
        .unwrap_or_else(|| panic!("missing {name}"))
}

pub fn counter(records: &Records, name: &str, filter: &[(&str, &str)]) -> u64 {
    let Data::Sum(sum) = latest(records, name) else { panic!("expected counter") };
    assert!(
        sum.is_monotonic && sum.aggregation_temporality() == AggregationTemporality::Cumulative
    );
    sum.data_points
        .iter()
        .filter(|p| matches(&p.attributes, filter))
        .map(|p| {
            let Some(number_data_point::Value::AsInt(value)) = p.value.as_ref() else {
                panic!("expected integer counter")
            };
            u64::try_from(*value).unwrap()
        })
        .sum()
}

fn samples(records: &Records, name: &str, filter: &[(&str, &str)]) -> u64 {
    let Data::Histogram(histogram) = latest(records, name) else { panic!("expected histogram") };
    assert!(histogram.aggregation_temporality() == AggregationTemporality::Cumulative);
    histogram.data_points.iter().filter(|p| matches(&p.attributes, filter)).map(|p| p.count).sum()
}

pub fn commands_with(records: &Records, outcome: &str) -> u64 {
    counter(
        records,
        "gesta.operation.count",
        &[("gesta.operation", "command"), ("gesta.outcome", outcome)],
    )
}

pub fn commands(records: &Records) {
    assert_eq!(counter(records, "gesta.event.appended", &[]), 3);
    for (outcome, count) in
        [("accepted", 2), ("unavailable", 1), ("duplicate", 1), ("id_reused", 1), ("rejected", 1)]
    {
        assert_eq!(commands_with(records, outcome), count, "{outcome} calls");
        let mut seen = 0;
        for span in records.spans.iter().filter(|s| {
            s.name == "gesta.command" && matches(&s.attributes, &[("gesta.outcome", outcome)])
        }) {
            seen += 1;
            assert!(
                records.spans.iter().any(|parent| {
                    parent.name == "gesta.http"
                        && parent.parent_span_id.is_empty()
                        && parent.span_id == span.parent_span_id
                        && parent.trace_id == span.trace_id
                }),
                "command missing HTTP parent"
            );
        }
        assert_eq!(seen, count, "{outcome} spans");
    }
}

pub fn outage(records: &Records, failures: u64) {
    assert_eq!(counter(records, "gesta.event.appended", &[]), 6);
    // Each credit retry schedules a fresh timer alongside the refund deadline.
    let timers = samples(records, "gesta.local.lateness", &[("gesta.local.kind", "timer")]);
    assert!(samples(records, "gesta.timer.lateness", &[]) > 0);
    assert_eq!(records.spans.iter().filter(|s| s.name == "gesta.timer").count() as u64, timers);
    assert!(records.spans.iter().any(|s| s.name == "gesta.saga.step"));
    let unavailable = [
        ("gesta.lane.family", "sink"),
        ("gesta.projection", "Feed"),
        ("gesta.outcome", "unavailable"),
    ];
    for metric in ["gesta.delivery.duration", "gesta.delivery.batch.size"] {
        assert_eq!(samples(records, metric, &unavailable), failures);
    }
    let sends = records
        .spans
        .iter()
        .filter(|s| s.name == "gesta.projection.write" && matches(&s.attributes, &unavailable));
    assert_eq!(sends.count() as u64, failures);
    assert!(records.spans.iter().any(|s| s.name == "gesta.alarm" && s.parent_span_id.is_empty()));
    for class in ["retrying", "dead"] {
        assert_eq!(counter(records, "gesta.delivery.entries", &[("gesta.entry.class", class)]), 0);
    }
    assert!(
        counter(records, "gesta.delivery.entries", &[("gesta.entry.class", "unavailable")]) > 0
    );
    let feed = [("gesta.projection", "Feed")];
    assert_eq!(samples(records, "gesta.outage.duration", &feed), 1);
    assert_eq!(counter(records, "gesta.lane.transition", &feed), 2);
    for (change, event, severity) in [
        ("outage", "gesta.dependency.outage", SeverityNumber::Warn),
        ("recovered", "gesta.dependency.recovered", SeverityNumber::Info),
    ] {
        let labels = [("gesta.projection", "Feed"), ("gesta.transition", change)];
        assert_eq!(counter(records, "gesta.lane.transition", &labels), 1);
        let mut logs =
            records.logs.iter().filter(|l| matches(&l.attributes, &[("gesta.event", event)]));
        let log = logs.next().expect("missing transition log");
        assert!(logs.next().is_none(), "duplicate transition log");
        assert!(matches(&log.attributes, &labels));
        assert_eq!(log.severity_number(), severity);
        assert!(
            records.spans.iter().any(|s| s.trace_id == log.trace_id && s.span_id == log.span_id),
            "transition log missing its span"
        );
    }
}
