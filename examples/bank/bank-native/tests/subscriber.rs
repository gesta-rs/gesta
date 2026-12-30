#![cfg(feature = "telemetry")]

#[path = "telemetry/receiver.rs"]
mod receiver;

use std::{sync::Arc, time::Duration};

use gesta_client::{Domain, Http, Token};
use gesta_conformance::fixture::{
    Activity, Credit, Ledger,
    settle::{Settle, SettleUp},
};
use gesta_core::{Address, Model, SendMeta};
use gesta_host::{CommandRequest, CommandResponse, DomainExt, Sent, TokenKeys};
use gesta_native::{Config, Stage, http::server_span};
use opentelemetry::{metrics::MeterProvider, trace::TracerProvider};
use opentelemetry_otlp::{SpanExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_proto::tonic::{common::v1::any_value::Value, trace::v1::Span};
use opentelemetry_sdk::{metrics::SdkMeterProvider, trace::SdkTracerProvider};
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::LocalSet,
};
use tracing::{Instrument, info_span};
use tracing_subscriber::prelude::*;

#[test]
fn application_owns_dispatch_and_providers() {
    // An SDK reads exporter headers and endpoints from the environment. Never forward the
    // caller's credentials, even to the local test receiver.
    if std::env::var_os("GESTA_SUBSCRIBER_FIXTURE").is_none() {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("OTEL_") {
                child.env_remove(key);
            }
        }
        let status = child
            .args(["--exact", "application_owns_dispatch_and_providers"])
            .env("GESTA_SUBSCRIBER_FIXTURE", "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let receiver = receiver::Receiver::start();
    let exporter = SpanExporter::builder()
        .with_http()
        .with_http_client(
            reqwest::blocking::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap(),
        )
        .with_endpoint(format!("{}/v1/traces", receiver.endpoint()))
        .build()
        .unwrap();
    let traces = SdkTracerProvider::builder().with_batch_exporter(exporter).build();
    let metrics = SdkMeterProvider::default();
    let layer = tracing_opentelemetry::layer()
        .with_tracer(traces.tracer("application"))
        .with_filter(tracing_subscriber::filter::filter_fn(|m| {
            m.is_span() && matches!(m.target(), "bank" | "gesta")
        }));
    let subscriber = tracing_subscriber::registry().with(layer);
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    use tracing::instrument::WithSubscriber;
    // Only the application future has a subscriber. Spawned local tasks must restore
    // the dispatch captured by the stage, without inheriting the opening span.
    let application = async {
        exercise_stage(&metrics).await;
        drop(info_span!(target: "bank", "after_stage"));
        propagation().await
    };
    let headers = LocalSet::new().block_on(&runtime, application.with_subscriber(subscriber));
    traces.shutdown().unwrap();
    metrics.shutdown().unwrap();
    let records = receiver.finish();
    let spans = &records.spans;
    let named = |name: &str| spans.iter().filter(|s| s.name == name).collect::<Vec<_>>();
    let one = |name: &str| {
        let found = named(name);
        assert_eq!(found.len(), 1, "{name}");
        found[0]
    };
    let child = |parent: &Span, name: &str| {
        let matching: Vec<_> = named(name)
            .into_iter()
            .filter(|s| s.trace_id == parent.trace_id && s.parent_span_id == parent.span_id)
            .collect();
        assert_eq!(matching.len(), 1, "{name}");
        matching[0]
    };
    assert!(one("after_stage").parent_span_id.is_empty());
    assert!(one("between_polls").parent_span_id.is_empty());
    assert_eq!(named("gesta.command").len(), 2);
    assert_eq!(named("gesta.read_after").len(), 2);
    for (name, outcome) in [("payment_one", "cancelled"), ("payment_two", "caught_up")] {
        let payment = one(name);
        assert!(payment.trace_id != one("opening").trace_id);
        child(child(payment, "gesta.command"), "gesta.object.commit");
        child(payment, "sibling");
        let wait = child(payment, "gesta.read_after");
        assert!(wait.attributes.iter().any(|a| a.key == "gesta.outcome" && matches!(a.value.as_ref().and_then(|v| v.value.as_ref()), Some(Value::StringValue(s)) if s == outcome)));
    }
    let prepared = child(one("gesta.decision"), "gesta.decision.prepare");
    child(prepared, "gesta.object.commit");
    assert!(named("gesta.decision.recovery").is_empty());
    let alarms = named("gesta.alarm");
    assert!(!alarms.is_empty() && alarms.iter().all(|s| s.parent_span_id.is_empty()));
    assert!(
        named("gesta.outbox.drain")
            .iter()
            .all(|s| alarms.iter().any(|a| a.span_id == s.parent_span_id))
    );
    assert!(
        named("gesta.delivery")
            .iter()
            .any(|s| named("gesta.outbox.drain").iter().any(|d| d.span_id == s.parent_span_id))
    );
    let incoming = named("gesta.http");
    assert_eq!(incoming.len(), 6);
    assert_eq!(incoming.iter().filter(|s| s.parent_span_id.is_empty()).count(), 5);
    assert!(incoming.iter().any(|s| s.trace_id == [0x11; 16] && s.parent_span_id == [0x22; 8]));
    let clients = named("gesta.http.client");
    assert_eq!(clients.len(), 4);
    assert_eq!(headers.len(), 2);
    for header in headers {
        assert!(clients.iter().any(|span| {
            let trace =
                opentelemetry::TraceId::from_bytes(span.trace_id.as_slice().try_into().unwrap());
            let id = opentelemetry::SpanId::from_bytes(span.span_id.as_slice().try_into().unwrap());
            header == format!("00-{trace}-{id}-01")
        }));
    }
}

async fn exercise_stage(metrics: &SdkMeterProvider) {
    let temp = tempfile::tempdir().unwrap();
    let model = Arc::new(
        Model::builder("Consumer")
            .aggregate::<Ledger>(|a| a.handles::<Credit>())
            .view::<Activity>(|v| v.of::<Ledger>().keyed_by_source())
            .decision::<Settle>(|d| d.reads::<Ledger>())
            .build()
            .unwrap(),
    );
    let host = info_span!(target: "bank", "opening").in_scope(|| {
        let stage = Stage::lock(&temp.path().join("data"), &model).unwrap();
        let config = Config {
            model,
            tokens: TokenKeys::for_tests(),
            vault: None,
            limits: Default::default(),
            read_wait: 5000,
            watch_age: 5000,
            handlers: Default::default(),
            resources: Default::default(),
        };
        let host = stage.open_with_meter(config, metrics.meter("consumer")).unwrap();
        host.activate().unwrap();
        host
    });
    let payment = |id: &'static str| {
        let host = host.clone();
        async move {
            let request = CommandRequest {
                command: "Credit".into(),
                payload: json!({"amount":7}),
                meta: SendMeta { command_id: id.into(), ..Default::default() },
            };
            let CommandResponse::Accepted { receipt } =
                host.command(&Address::aggregate("Ledger", id), &request).await.unwrap()
            else {
                panic!()
            };
            drop(info_span!(target: "bank", "sibling"));
            let token = Token::decode(&receipt.token).unwrap();
            host.read_after(&Address::view("Activity", id), &token).await.unwrap()
        }
    };
    let mut first = Box::pin(payment("one").instrument(info_span!(target: "bank", "payment_one")));
    let mut second = Box::pin(payment("two").instrument(info_span!(target: "bank", "payment_two")));
    std::future::poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(second.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(info_span!(target: "bank", "between_polls"));
    drop(first);
    let scheduler = info_span!(target: "bank", "unrelated").in_scope(|| host.start());
    let read = second.await;
    assert!(read.caught_up && read.snapshot.state["events"] == 1);
    let move_one = SettleUp { from: "one".into(), to: "two".into(), amount: 1 };
    let result = DomainExt::decide::<Settle>(&host, &move_one, "settle").await.unwrap();
    assert!(matches!(result, Sent::Accepted { .. }));
    scheduler.abort();
    assert!(scheduler.await.unwrap_err().is_cancelled());
}

async fn propagation() -> Vec<String> {
    let mut sent = Vec::new();
    let parent = "00-11111111111111111111111111111111-2222222222222222-01";
    for (trusted, values) in [
        (false, vec![parent]),
        (true, vec![]),
        (true, vec![parent, parent]),
        (true, vec!["bad"]),
        (true, vec!["00-00000000000000000000000000000000-2222222222222222-01"]),
        (true, vec![parent]),
    ] {
        let mut headers = reqwest::header::HeaderMap::new();
        for value in values {
            headers.append("traceparent", value.parse().unwrap());
        }
        drop(server_span(&headers, trusted));
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let destination = format!("http://{}", other.local_addr().unwrap());
    for (trusted, redirect, expected) in [
        (&origin, &origin, true),
        (&origin, &destination, true),
        (&destination, &origin, false),
        (&origin.replace("http:", "https:"), &destination, false),
    ] {
        let client = Http::new(&origin).trace_to(trusted).unwrap().timeout(Duration::from_secs(1));
        let receive = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") && request.len() < 8192 {
                request.push(socket.read_u8().await.unwrap());
            }
            let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
            let parent = request.lines().find_map(|line| line.strip_prefix("traceparent: "));
            assert_eq!(parent.is_some(), expected);
            if let Some(value) = parent {
                sent.push(value.to_owned());
            }
            assert!(!request.contains("baggage"));
            socket.write_all(format!("HTTP/1.1 302 Found\r\nLocation: {redirect}/redirect\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        };
        let (result, ()) = tokio::join!(client.get::<serde_json::Value>("/"), receive);
        assert!(matches!(result, Err(gesta_client::Error::Status { status: 302, .. })));
    }
    sent
}
