//! The bank owns its SDK and dispatch. No global subscriber, provider or propagator.

mod batch;
mod config;

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use opentelemetry::{
    InstrumentationScope, KeyValue,
    metrics::{Meter, MeterProvider},
    trace::TracerProvider,
};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{
    LogExporter, MetricExporter, Protocol, SpanExporter, WithExportConfig, WithHttpConfig,
};
use opentelemetry_sdk::{
    Resource,
    error::OTelSdkResult,
    logs::SdkLoggerProvider,
    metrics::{
        PeriodicReader, SdkMeterProvider, Stream, Temporality, data::ResourceMetrics,
        exporter::PushMetricExporter,
    },
    trace::SdkTracerProvider,
};
use reqwest::blocking::Client;
use tracing::Dispatch;
use tracing_subscriber::{Layer, filter::filter_fn, layer::SubscriberExt};

const EXPORT: Duration = Duration::from_secs(5);
const SHUTDOWN: Duration = Duration::from_secs(10);
const COLLECTION: Duration = Duration::from_secs(60);

pub(crate) struct Telemetry {
    dispatch: Dispatch,
    traces: SdkTracerProvider,
    logs: SdkLoggerProvider,
    metrics: SdkMeterProvider,
    diagnostics: Diagnostics,
}

fn scope() -> InstrumentationScope {
    InstrumentationScope::builder("gesta").with_version(env!("CARGO_PKG_VERSION")).build()
}

fn http<T: WithExportConfig + WithHttpConfig>(
    builder: T,
    client: &Client,
    endpoint: &str,
    signal: &str,
) -> T {
    builder
        .with_http_client(client.clone())
        .with_protocol(Protocol::HttpBinary)
        .with_timeout(EXPORT)
        .with_endpoint(format!("{endpoint}/v1/{signal}"))
}

/// Construct the blocking transport before entering the current-thread runtime.
pub(crate) fn start() -> Result<Option<Telemetry>, String> {
    let Some(config::Config { endpoint, resource, sampler, rate }) = config::read()? else {
        return Ok(None);
    };
    let client = Client::builder()
        .timeout(EXPORT)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| "cannot initialize OTLP transport")?;
    let spans = http(SpanExporter::builder().with_http(), &client, &endpoint, "traces")
        .build()
        .map_err(|_| "cannot initialize trace export")?;
    let logs = http(LogExporter::builder().with_http(), &client, &endpoint, "logs")
        .build()
        .map_err(|_| "cannot initialize log export")?;
    let metrics = http(MetricExporter::builder().with_http(), &client, &endpoint, "metrics")
        .with_temporality(Temporality::Cumulative)
        .build()
        .map_err(|_| "cannot initialize metric export")?;

    let diagnostics = Diagnostics::default();
    let spans = batch::spans(spans, &resource, diagnostics.traces.clone())?;
    let logs = batch::logs(logs, &resource, diagnostics.logs.clone())?;
    let traces = SdkTracerProvider::builder()
        .with_resource(resource.clone())
        .with_sampler(sampler)
        .with_span_processor(spans)
        .build();
    let logs = SdkLoggerProvider::builder()
        .with_resource(resource.clone())
        .with_log_processor(logs)
        .build();
    let metrics = metric_provider(resource, metrics, &diagnostics);

    let spans = tracing_opentelemetry::layer()
        .with_tracer(traces.tracer_with_scope(scope()))
        .with_location(false)
        .with_threads(false)
        .with_target(false)
        .with_tracked_inactivity(false)
        .with_filter(filter_fn(|meta| meta.is_span() && matches!(meta.target(), "gesta" | "bank")));
    let events = OpenTelemetryTracingBridge::new(&logs)
        .with_filter(filter_fn(|meta| meta.is_event() && meta.target() == "gesta"));
    let dispatch = Dispatch::new(tracing_subscriber::registry().with(spans).with(events));
    eprintln!("telemetry: root sampling rate={rate}");
    Ok(Some(Telemetry { dispatch, traces, logs, metrics, diagnostics }))
}

fn metric_provider(
    resource: Resource,
    exporter: impl PushMetricExporter,
    diagnostics: &Diagnostics,
) -> SdkMeterProvider {
    let reader = PeriodicReader::builder(Metrics { exporter, failed: diagnostics.metrics.clone() })
        .with_interval(COLLECTION)
        .build();
    let metrics = SdkMeterProvider::builder()
        .with_resource(resource)
        .with_reader(reader)
        // SDK 0.32 counts neither the empty set nor overflow against the limit.
        // Leave aggregation unset to retain the instruments' bucket boundaries.
        .with_view(|_| Stream::builder().with_cardinality_limit(256 - 2).build().ok())
        .build();
    diagnostics.observe(&metrics.meter_with_scope(scope()));
    metrics
}

impl Telemetry {
    pub(crate) fn meter(&self) -> Meter {
        self.metrics.meter_with_scope(scope())
    }

    pub(crate) fn dispatch(&self) -> &Dispatch {
        &self.dispatch
    }

    /// Called after dropping all producers. The SDK metric reader can wait beyond
    /// its requested timeout, so enforce one deadline outside all three providers.
    pub(crate) fn shutdown(self) {
        let deadline = Instant::now() + SHUTDOWN;
        let Self { dispatch, traces, logs, metrics, diagnostics } = self;
        drop(dispatch);
        let (done, ack) = mpsc::sync_channel(3);
        let span_done = done.clone();
        let log_done = done.clone();
        thread::spawn(move || {
            let result =
                traces.shutdown_with_timeout(deadline.saturating_duration_since(Instant::now()));
            let _ = span_done.send(result);
        });
        thread::spawn(move || {
            let result =
                logs.shutdown_with_timeout(deadline.saturating_duration_since(Instant::now()));
            let _ = log_done.send(result);
        });

        // Include flush losses in the final collection, but don't let a stalled
        // batch prevent the independent metric path from making its last attempt.
        let mut pending = 3;
        let mut failed = false;
        while pending > 1 {
            let Ok(result) =
                ack.recv_timeout((deadline - EXPORT).saturating_duration_since(Instant::now()))
            else {
                break;
            };
            failed |= result.is_err();
            pending -= 1;
        }
        thread::spawn(move || {
            let _ = done.send(metrics.shutdown());
        });
        while pending > 0 {
            let Ok(result) = ack.recv_timeout(deadline.saturating_duration_since(Instant::now()))
            else {
                break;
            };
            failed |= result.is_err();
            pending -= 1;
        }
        if failed || pending != 0 {
            eprintln!("telemetry: shutdown incomplete");
        }
        diagnostics.report();
    }
}

#[derive(Default, Debug)]
struct Loss {
    queue_full: AtomicU64,
    export_failed: AtomicU64,
    failed_batches: AtomicU64,
}

impl Loss {
    fn full(&self) {
        self.queue_full.fetch_add(1, Ordering::Relaxed);
    }

    fn abandoned(&self, records: usize) {
        self.export_failed.fetch_add(records as u64, Ordering::Relaxed);
    }

    fn failed_batch(&self, records: usize) {
        self.failed_batches.fetch_add(1, Ordering::Relaxed);
        self.abandoned(records);
    }

    fn snapshot(&self) -> (u64, u64, u64) {
        (
            self.queue_full.load(Ordering::Relaxed),
            self.export_failed.load(Ordering::Relaxed),
            self.failed_batches.load(Ordering::Relaxed),
        )
    }
}

#[derive(Default)]
struct Diagnostics {
    traces: Arc<Loss>,
    logs: Arc<Loss>,
    metrics: Arc<AtomicU64>,
}

impl Diagnostics {
    fn observe(&self, meter: &Meter) {
        let signals = [("trace", self.traces.clone()), ("log", self.logs.clone())];
        // The reader pulls these values. Neither queue ever calls the metric path.
        let _dropped = meter
            .u64_observable_counter("gesta.telemetry.dropped")
            .with_unit("{record}")
            .with_callback(move |observer| {
                for (signal, loss) in &signals {
                    let (full, failed, _) = loss.snapshot();
                    for (reason, count) in [("queue_full", full), ("export_failed", failed)] {
                        if count != 0 {
                            observer.observe(
                                count,
                                &[
                                    KeyValue::new("gesta.signal", *signal),
                                    KeyValue::new("gesta.reason", reason),
                                ],
                            );
                        }
                    }
                }
            })
            .build();
    }

    fn report(&self) {
        for (signal, loss) in [("trace", &self.traces), ("log", &self.logs)] {
            let (full, failed, batches) = loss.snapshot();
            eprintln!(
                "telemetry: signal={signal} queue_full={full} export_failed={failed} failed_batches={batches}"
            );
        }
        eprintln!(
            "telemetry: signal=metric failed_batches={}",
            self.metrics.load(Ordering::Relaxed)
        );
    }
}

// Cumulative metric export can recover on the next collection. A failed batch
// is evidence of an error, not of a particular number of discarded records.
struct Metrics<E> {
    exporter: E,
    failed: Arc<AtomicU64>,
}

impl<E: PushMetricExporter> PushMetricExporter for Metrics<E> {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        self.exporter.export(metrics).await.inspect_err(|_| {
            self.failed.fetch_add(1, Ordering::Relaxed);
        })
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.exporter.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.exporter.shutdown_with_timeout(timeout)
    }

    fn temporality(&self) -> Temporality {
        self.exporter.temporality()
    }
}

#[cfg(test)]
mod tests {
    use opentelemetry_sdk::{
        error::OTelSdkError,
        metrics::data::{AggregatedMetrics, MetricData},
    };

    use super::*;

    // Inspect actual SDK aggregation and then fail the diagnostic path itself.
    struct Reject;

    impl PushMetricExporter for Reject {
        async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
            let data = |name| {
                metrics
                    .scope_metrics()
                    .flat_map(|scope| scope.metrics())
                    .find(|m| m.name() == name)
                    .unwrap()
                    .data()
            };
            for (name, sets, total, overflow) in [("below", 12, 13, 0), ("above", 256, 302, 46)] {
                let AggregatedMetrics::U64(MetricData::Histogram(histogram)) = data(name) else {
                    panic!("missing histogram");
                };
                assert_eq!(histogram.data_points().count(), sets);
                assert_eq!(histogram.data_points().map(|p| p.count()).sum::<u64>(), total);
                let mut spilled = 0;
                for point in histogram.data_points() {
                    assert!(point.bounds().eq([1.0, 2.0]));
                    assert_eq!(point.bucket_counts().last(), Some(point.count()));
                    if point.attributes().any(|a| a == &KeyValue::new("otel.metric.overflow", true))
                    {
                        spilled += point.count();
                    }
                }
                assert_eq!(spilled, overflow);
            }
            let AggregatedMetrics::U64(MetricData::Sum(dropped)) = data("gesta.telemetry.dropped")
            else {
                panic!("missing loss counter");
            };
            assert_eq!(dropped.data_points().count(), 2);
            assert_eq!(dropped.data_points().map(|p| p.value()).sum::<u64>(), 8);
            Err(OTelSdkError::InternalFailure("collector unavailable".into()))
        }

        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }

        fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
            Ok(())
        }

        fn temporality(&self) -> Temporality {
            Temporality::Cumulative
        }
    }

    #[test]
    fn overflow_preserves_totals_and_diagnostic_failure_does_not_recurse() {
        let diagnostics = Diagnostics::default();
        let provider = metric_provider(Resource::builder_empty().build(), Reject, &diagnostics);
        let meter = provider.meter_with_scope(scope());
        for (name, count) in [("below", 11_i64), ("above", 300)] {
            let histogram = meter.u64_histogram(name).with_boundaries(vec![1.0, 2.0]).build();
            histogram.record(3, &[]);
            for value in 0..count {
                histogram.record(3, &[KeyValue::new("dimension", value)]);
            }
            // Existing sets stay live even after overflow.
            histogram.record(3, &[KeyValue::new("dimension", 0_i64)]);
        }
        diagnostics.traces.full();
        diagnostics.logs.failed_batch(7);
        assert!(provider.shutdown().is_err());
        assert_eq!(diagnostics.metrics.load(Ordering::Relaxed), 1);
        assert_eq!(diagnostics.traces.snapshot(), (1, 0, 0));
        assert_eq!(diagnostics.logs.snapshot(), (0, 7, 1));
    }
}
