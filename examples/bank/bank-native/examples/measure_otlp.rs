//! Loopback receiver for scripts/native_baseline.py. One bank process per collection.

#[path = "../tests/telemetry/receiver.rs"]
mod receiver;

use std::{
    collections::HashSet,
    io::{self, Write},
};

use opentelemetry_proto::tonic::{
    common::v1::any_value::Value,
    metrics::v1::{metric::Data, number_data_point},
};
use serde_json::json;

fn main() {
    let receiver = receiver::Receiver::start();
    println!("{}", receiver.endpoint());
    io::stdout().flush().unwrap();
    let mut line = String::new();
    io::stdin().read_line(&mut line).unwrap();
    if line.trim() != "finish" {
        return;
    }
    let records = receiver.finish();
    let (mut commands, mut drains, mut drops) = (0, 0, 0);
    let (mut points, mut sets, mut classic, mut peak) = (0, 0, 0, 0);
    // Count every exported point for traffic, but only the last cumulative value
    // per instrument for volume. The bank does not evict attribute sets.
    let mut seen = HashSet::new();
    for metric in records.metrics.iter().rev() {
        let latest = seen.insert(&metric.name);
        let (count, series) = match metric.data.as_ref().unwrap() {
            Data::Histogram(h) => {
                let mut series = 0;
                for p in &h.data_points {
                    series += p.bucket_counts.len() + 2;
                    if latest && metric.name == "gesta.outbox.remaining" {
                        drains += p.count;
                    }
                    if latest && metric.name == "gesta.operation.duration" && p.attributes.iter().any(|kv| {
                        kv.key == "gesta.operation" && matches!(kv.value.as_ref().and_then(|v| v.value.as_ref()), Some(Value::StringValue(v)) if v == "command")
                    }) {
                        commands += p.count;
                    }
                }
                (h.data_points.len(), series)
            }
            Data::Sum(s) => {
                if latest && metric.name == "gesta.telemetry.dropped" {
                    for point in &s.data_points {
                        let Some(number_data_point::Value::AsInt(value)) = point.value else {
                            panic!("expected integer loss counter")
                        };
                        drops += value;
                    }
                }
                (s.data_points.len(), s.data_points.len())
            }
            _ => panic!("unexpected aggregation"),
        };
        points += count;
        if latest {
            sets += count;
            classic += series;
            peak = peak.max(count);
        }
    }
    assert!(commands > 0 && drains > 0 && peak <= 256);
    println!(
        "{}",
        json!({
            "commands": commands, "drains": drains, "batches": records.wire.len(),
            "bytes": records.wire.iter().map(Vec::len).sum::<usize>(),
            "spans": records.spans.len(), "logs": records.logs.len(), "points": points,
            "sets": sets, "peak_sets": peak, "classic_series": classic, "drops": drops,
        })
    );
}
