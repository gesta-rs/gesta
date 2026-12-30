//! Isolated candidate format. Neither the bank nor the runtime reads this schema.
#![cfg(feature = "telemetry")]

use std::sync::mpsc::{self, Receiver, Sender};

use opentelemetry::{
    Context,
    trace::{Link, Span, SpanContext, SpanId, TraceFlags, TraceId, Tracer, TracerProvider},
};
use opentelemetry_proto::tonic::trace::v1::Span as WireSpan;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{Sampler, SdkTracerProvider, SpanData, SpanExporter},
};
use prost::Message;
use rusqlite::{Connection, params};

const CAP: usize = 3;
const WIDTH: usize = 25;
const QUEUE: &str = "CREATE TABLE pending (seq INTEGER PRIMARY KEY, amount INTEGER NOT NULL)";
const MIGRATE: &str = "ALTER TABLE pending ADD COLUMN producer BLOB";

// No headers, trace state or baggage. Even these bytes correlate durable rows with
// external traces, including unsampled producers, until those rows are purged.
fn encode(context: &SpanContext) -> [u8; WIDTH] {
    let mut bytes = [0; WIDTH];
    bytes[..16].copy_from_slice(&context.trace_id().to_bytes());
    bytes[16..24].copy_from_slice(&context.span_id().to_bytes());
    bytes[24] = u8::from(context.is_sampled());
    bytes
}

fn decode(bytes: &[u8]) -> Option<Link> {
    let bytes: &[u8; WIDTH] = bytes.try_into().ok()?;
    let context = SpanContext::new(
        TraceId::from_bytes(bytes[..16].try_into().unwrap()),
        SpanId::from_bytes(bytes[16..24].try_into().unwrap()),
        TraceFlags::new(bytes[24]),
        true,
        Default::default(),
    );
    context.is_valid().then(|| Link::with_context(context))
}

#[derive(Debug)]
struct Capture(Sender<SpanData>);

impl SpanExporter for Capture {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        for span in batch {
            assert!(self.0.send(span).is_ok());
        }
        Ok(())
    }
}

fn sdk(sampler: Sampler) -> (SdkTracerProvider, Receiver<SpanData>) {
    let (tx, rx) = mpsc::channel();
    let provider = SdkTracerProvider::builder()
        .with_sampler(sampler)
        .with_max_links_per_span(128)
        .with_simple_exporter(Capture(tx))
        .build();
    (provider, rx)
}

fn produce(db: &Connection, provider: &SdkTracerProvider, seq: i64) -> SpanContext {
    let span = provider.tracer("fixture").start("produce");
    let context = span.span_context();
    assert!(context.is_valid());
    db.execute("INSERT INTO pending VALUES (?1, 1, ?2)", params![seq, &encode(context)[..]])
        .unwrap();
    context.clone()
}

fn deliver(db: &mut Connection) -> SpanData {
    let (provider, exported) = sdk(Sampler::AlwaysOn);
    let mut links = Vec::with_capacity(CAP);
    {
        let mut statement = db.prepare("SELECT producer FROM pending ORDER BY seq").unwrap();
        let mut rows = statement.query([]).unwrap();
        while links.len() < CAP
            && let Some(row) = rows.next().unwrap()
        {
            if let Some(link) = row.get_ref(0).unwrap().as_blob().ok().and_then(decode) {
                links.push(link);
            }
        }
    }
    let tracer = provider.tracer("fixture");
    let mut span = tracer
        .span_builder("deliver")
        .with_links(links)
        .start_with_context(&tracer, &Context::new());
    // Commit every effect, even for rows without links. The receiver deduplicates
    // on its message sequence, never on telemetry or the attempt's identity.
    let tx = db.transaction().unwrap();
    tx.execute("INSERT OR IGNORE INTO applied SELECT seq, amount FROM pending", []).unwrap();
    tx.commit().unwrap();
    span.end();
    provider.shutdown().unwrap();
    exported.try_recv().unwrap()
}

fn retained_bytes(db: &Connection) -> i64 {
    db.query_row("SELECT coalesce(sum(length(producer)), 0) FROM pending", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn lost_answer_then_restart_links_original_producers_without_reapplying() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("batch.db");
    let mut db = Connection::open(&path).unwrap();
    db.execute(QUEUE, []).unwrap();
    db.execute("INSERT INTO pending VALUES (1, 1)", []).unwrap(); // old row
    db.execute(MIGRATE, []).unwrap();
    db.execute("CREATE TABLE applied (seq INTEGER PRIMARY KEY, amount INTEGER NOT NULL)", [])
        .unwrap();
    let (on, sampled) = sdk(Sampler::AlwaysOn);
    let (off, unsampled) = sdk(Sampler::AlwaysOff);
    let first = produce(&db, &on, 2);
    db.execute("INSERT INTO pending VALUES (3, 1, NULL)", []).unwrap(); // missing
    let second = produce(&db, &off, 4);
    let third = produce(&db, &on, 5);
    let overflow = produce(&db, &on, 6);
    on.shutdown().unwrap();
    off.shutdown().unwrap();
    assert!(!second.is_sampled());
    assert!(unsampled.try_recv().is_err());
    assert!(sampled.try_iter().map(|s| s.span_context).eq([
        first.clone(),
        third.clone(),
        overflow
    ]));

    let original = deliver(&mut db);
    assert_eq!(db.changes(), 6);
    // Lose the answer after target commit but before source acknowledgement.
    drop(db);
    let mut db = Connection::open(path).unwrap();
    let retained = retained_bytes(&db);
    assert_eq!(retained, 100);
    let retry = deliver(&mut db);
    assert_eq!(db.changes(), 0);
    let total: i64 = db.query_row("SELECT sum(amount) FROM applied", [], |r| r.get(0)).unwrap();
    assert_eq!(total, 6);
    assert!(original.span_context.trace_id() != retry.span_context.trace_id());
    assert!(original.span_context.span_id() != retry.span_context.span_id());
    for attempt in [original, retry] {
        assert!(attempt.parent_span_id == SpanId::INVALID);
        assert_eq!(attempt.links.len(), 3);
        assert_eq!(attempt.links.dropped_count, 0);
        for (link, producer) in attempt.links.iter().zip([&first, &second, &third]) {
            let linked = &link.span_context;
            assert!(linked.is_remote());
            assert!(linked.trace_id() == producer.trace_id());
            assert!(linked.span_id() == producer.span_id());
            assert_eq!(linked.is_sampled(), producer.is_sampled());
            assert!(attempt.span_context.trace_id() != producer.trace_id());
        }
        let wire = WireSpan::from(attempt).encode_to_vec();
        let decoded = WireSpan::decode(&wire[..]).unwrap();
        assert!(decoded.parent_span_id.is_empty());
        assert_eq!(decoded.links.len(), CAP);
        for (link, producer) in decoded.links.iter().zip([&first, &second, &third]) {
            assert!(link.trace_id == producer.trace_id().to_bytes());
            assert!(link.span_id == producer.span_id().to_bytes());
            assert_eq!(link.flags & 1, u32::from(producer.is_sampled()));
        }
        let size = decoded.encoded_len();
        let bare = WireSpan { links: vec![], ..decoded };
        eprintln!("otlp_link_bytes={}", size - bare.encoded_len());
    }
    assert_eq!(db.execute("DELETE FROM pending", []).unwrap(), 6);
    let remaining = retained_bytes(&db);
    assert_eq!(remaining, 0);
    eprintln!(
        "context_bytes={WIDTH} cap={CAP} retained_after_restart={retained} retained_after_ack={remaining}"
    );
}

// Compare physical writes for the same single transaction. A truncated WAL excludes
// setup and migration. Deleting live rows does not erase WAL frames or backups.
#[test]
fn sqlite_inline_context_write_cost() {
    let dir = tempfile::tempdir().unwrap();
    for (mode, columns) in
        [("baseline", "n, 1"), ("nullable", "n, 1, NULL"), ("linked", "n, 1, zeroblob(25)")]
    {
        let path = dir.path().join(format!("{mode}.db"));
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;",
        )
        .unwrap();
        db.execute(QUEUE, []).unwrap();
        if mode != "baseline" {
            db.execute(MIGRATE, []).unwrap();
        }
        db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
        let writes = db
            .execute(
                &format!(
            "WITH RECURSIVE rows(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM rows WHERE n<1024)
             INSERT INTO pending SELECT {columns} FROM rows"
        ),
                [],
            )
            .unwrap();
        assert_eq!(writes, 1024);
        let wal_bytes = path.with_extension("db-wal").metadata().unwrap().len();
        let live = if mode == "baseline" { 0 } else { retained_bytes(&db) };
        let deletes = db.execute("DELETE FROM pending", []).unwrap();
        let purge_bytes = path.with_extension("db-wal").metadata().unwrap().len() - wal_bytes;
        eprintln!(
            "{mode} inserts={writes} live_context_bytes={live} insert_wal_bytes={wal_bytes} deletes={deletes} delete_wal_bytes={purge_bytes}"
        );
    }
}
